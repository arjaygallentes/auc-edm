# Airflow DAG Patterns for Data Migration

## Overview

This document provides Airflow DAG patterns for the tiered migration approach, including chunked partition tasks for Tier 1 tables.

---

## DAG Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                          AIRFLOW DAG ARCHITECTURE                                │
└─────────────────────────────────────────────────────────────────────────────────┘

                              ┌─────────────────────┐
                              │   migration_master  │
                              │        DAG          │
                              └──────────┬──────────┘
                                         │
            ┌────────────────────────────┼────────────────────────────┐
            │                            │                            │
            ▼                            ▼                            ▼
   ┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
   │  Phase 1        │         │  Phase 2        │         │  Phase 3        │
   │  Tier 3         │────────▶│  Tier 2         │────────▶│  Tier 1         │
   │  (Reference)    │         │  (Core)         │         │  (High Volume)  │
   └─────────────────┘         └─────────────────┘         └─────────────────┘
            │                            │                            │
            ▼                            ▼                            ▼
   ┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
   │ migrate_branches│         │migrate_accounts │         │migrate_         │
   │ migrate_regions │         │migrate_customers│         │ transactions    │
   │ migrate_...     │         │migrate_orders   │         │migrate_audit_   │
   │ (50-100 DAGs)   │         │(~50 DAGs)       │         │ logs            │
   └─────────────────┘         └─────────────────┘         │(~10 DAGs)       │
                                                           └─────────────────┘
```

---

## Tier 1 DAG: Chunked Partitions

### DAG Structure

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                     DAG: migrate_transactions (Tier 1)                           │
└─────────────────────────────────────────────────────────────────────────────────┘

   extract (TaskGroup)
   ┌─────────────────────────────────────────────────────────────────────────────┐
   │  ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐               │
   │  │ chunk_00        │ │ chunk_01        │ │ chunk_02        │               │
   │  │ 2020-01_2020-06 │ │ 2020-07_2020-12 │ │ 2021-01_2021-06 │   ...        │
   │  └────────┬────────┘ └────────┬────────┘ └────────┬────────┘               │
   │           │                   │                   │                         │
   │           └───────────────────┼───────────────────┘                         │
   │                               │                                             │
   └───────────────────────────────┼─────────────────────────────────────────────┘
                                   │
                                   ▼
                          ┌────────────────┐
                          │    validate    │
                          └────────┬───────┘
                                   │
                          ┌────────▼───────┐
                          │notify_quarantine│
                          └────────┬───────┘
                                   │
                          ┌────────▼───────┐
                          │   transform    │
                          └────────┬───────┘
                                   │
                          ┌────────▼───────┐
                          │      load      │
                          └────────┬───────┘
                                   │
                          ┌────────▼───────┐
                          │    cleanup     │
                          └────────────────┘
```

### Python Implementation

```python
# dags/tier1/migrate_transactions.py

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta

# Configuration
ENTITY = 'transactions'
CHUNK_MONTHS = 6
START_YEAR = 2020
END_YEAR = 2025

def generate_chunks():
    """Generate 6-month chunks for extraction"""
    chunks = []
    current = datetime(START_YEAR, 1, 1)
    end = datetime(END_YEAR, 1, 1)
    idx = 0
    
    while current < end:
        chunk_end = current + relativedelta(months=CHUNK_MONTHS)
        if chunk_end > end:
            chunk_end = end
        
        chunks.append({
            'index': idx,
            'start': current.strftime('%Y-%m-%d'),
            'end': chunk_end.strftime('%Y-%m-%d'),
            'label': f"{current.strftime('%Y-%m')}_{(chunk_end - timedelta(days=1)).strftime('%Y-%m')}"
        })
        
        current = chunk_end
        idx += 1
    
    return chunks

CHUNKS = generate_chunks()

default_args = {
    'owner': 'data-migration',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
    'execution_timeout': timedelta(hours=2),
    'email_on_failure': True,
    'email': ['data-team@company.com'],
}

with DAG(
    dag_id=f'migrate_{ENTITY}',
    default_args=default_args,
    description=f'Migration for {ENTITY} (Tier 1 - Chunked Partitions)',
    schedule_interval=None,  # Manual trigger
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_tasks=4,  # Max concurrent chunk tasks
    tags=['migration', 'tier1', ENTITY],
    doc_md=f"""
    ## {ENTITY.title()} Migration DAG
    
    **Tier**: 1 (High Volume)
    **Estimated Rows**: 300M+
    **Chunks**: {len(CHUNKS)} (6 months each)
    
    ### Chunk Tasks
    Each chunk extracts ~30M rows covering 6 months of data.
    Chunks run in parallel (max 4 concurrent).
    
    ### Retry Behavior
    Failed chunks can be retried individually without
    re-extracting successful chunks.
    """,
) as dag:
    
    # =========================================================================
    # EXTRACT: Chunked partition tasks
    # =========================================================================
    with TaskGroup('extract', tooltip='Parallel chunk extraction') as extract_group:
        for chunk in CHUNKS:
            BashOperator(
                task_id=f"chunk_{chunk['index']:02d}_{chunk['label']}",
                bash_command=f"""
                    /opt/migrator/bin/migrator extract \\
                        --entity={ENTITY} \\
                        --start-date="{chunk['start']}" \\
                        --end-date="{chunk['end']}" \\
                        --batch-size=50000 \\
                        --parallelism=6
                """,
                pool='tier1_extraction_pool',
                doc_md=f"Extract {chunk['label']} (~30M rows)",
            )
    
    # =========================================================================
    # VALIDATE: Stream through all extracted data
    # =========================================================================
    validate = BashOperator(
        task_id='validate',
        bash_command=f'/opt/migrator/bin/migrator validate --entity={ENTITY}',
        execution_timeout=timedelta(hours=8),
        pool='validation_pool',
        doc_md='Validate all extracted records against rules',
    )
    
    # =========================================================================
    # NOTIFY: Alert on quarantine records
    # =========================================================================
    notify_quarantine = BashOperator(
        task_id='notify_quarantine',
        bash_command=f'/opt/migrator/bin/migrator notify --entity={ENTITY} --type=quarantine',
        doc_md='Send notification if quarantine records exist',
    )
    
    # =========================================================================
    # TRANSFORM: Map to target schema
    # =========================================================================
    transform = BashOperator(
        task_id='transform',
        bash_command=f'/opt/migrator/bin/migrator transform --entity={ENTITY}',
        execution_timeout=timedelta(hours=4),
        pool='transform_pool',
        doc_md='Transform valid records to target schema',
    )
    
    # =========================================================================
    # LOAD: Bulk insert to target
    # =========================================================================
    load = BashOperator(
        task_id='load',
        bash_command=f'/opt/migrator/bin/migrator load --entity={ENTITY} --use-tablock',
        execution_timeout=timedelta(hours=4),
        pool='load_pool',
        doc_md='Load transformed records to target database',
    )
    
    # =========================================================================
    # CLEANUP: Remove staging data
    # =========================================================================
    cleanup = BashOperator(
        task_id='cleanup',
        bash_command=f'/opt/migrator/bin/migrator cleanup --entity={ENTITY} --retain-days=7',
        doc_md='Clean up staging tables (retain 7 days for debugging)',
    )
    
    # =========================================================================
    # Task Dependencies
    # =========================================================================
    extract_group >> validate >> notify_quarantine >> transform >> load >> cleanup
```

---

## Tier 2 DAG: Single Task with Internal Parallelism

```python
# dags/tier2/migrate_accounts.py

from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

ENTITY = 'accounts'

default_args = {
    'owner': 'data-migration',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id=f'migrate_{ENTITY}',
    default_args=default_args,
    description=f'Migration for {ENTITY} (Tier 2)',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['migration', 'tier2', ENTITY],
) as dag:
    
    # Single extract task - internal parallelism via Go
    extract = BashOperator(
        task_id='extract',
        bash_command=f"""
            /opt/migrator/bin/migrator extract \\
                --entity={ENTITY} \\
                --batch-size=10000 \\
                --parallelism=4
        """,
        execution_timeout=timedelta(hours=2),
        pool='tier2_extraction_pool',
    )
    
    validate = BashOperator(
        task_id='validate',
        bash_command=f'/opt/migrator/bin/migrator validate --entity={ENTITY}',
        execution_timeout=timedelta(hours=2),
    )
    
    transform = BashOperator(
        task_id='transform',
        bash_command=f'/opt/migrator/bin/migrator transform --entity={ENTITY}',
    )
    
    load = BashOperator(
        task_id='load',
        bash_command=f'/opt/migrator/bin/migrator load --entity={ENTITY}',
    )
    
    cleanup = BashOperator(
        task_id='cleanup',
        bash_command=f'/opt/migrator/bin/migrator cleanup --entity={ENTITY}',
    )
    
    extract >> validate >> transform >> load >> cleanup
```

---

## Tier 3 DAG: Grouped Reference Data

```python
# dags/tier3/migrate_reference_data.py

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta

# Group related reference tables
REFERENCE_GROUPS = {
    'geography': ['regions', 'countries', 'branches'],
    'financial': ['currencies', 'payment_methods', 'account_types'],
    'catalog': ['product_categories', 'products'],
    'system': ['status_codes', 'customer_types'],
}

with DAG(
    dag_id='migrate_reference_data',
    description='Migration for Tier 3 reference tables',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['migration', 'tier3', 'reference'],
) as dag:
    
    previous_group = None
    
    for group_name, entities in REFERENCE_GROUPS.items():
        with TaskGroup(group_name) as group:
            for entity in entities:
                BashOperator(
                    task_id=f'migrate_{entity}',
                    bash_command=f"""
                        /opt/migrator/bin/migrator extract --entity={entity} && \\
                        /opt/migrator/bin/migrator validate --entity={entity} && \\
                        /opt/migrator/bin/migrator transform --entity={entity} && \\
                        /opt/migrator/bin/migrator load --entity={entity}
                    """,
                    execution_timeout=timedelta(minutes=30),
                    pool='tier3_pool',
                )
        
        # Chain groups based on dependencies
        if previous_group:
            previous_group >> group
        previous_group = group
```

---

## Master Orchestration DAG

```python
# dags/migration_master.py

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from datetime import datetime, timedelta

# Entity configurations by tier
TIER1_ENTITIES = ['transactions', 'audit_logs', 'transaction_details']
TIER2_ENTITIES = ['accounts', 'customers', 'orders', 'payments']

def check_dependencies_complete(**context):
    """Check if dependent entities are migrated"""
    hook = MsSqlHook(mssql_conn_id='target_db')
    # Add dependency checks here
    return True

def check_quarantine_threshold(**context):
    """Check if quarantine rate is acceptable"""
    hook = MsSqlHook(mssql_conn_id='quarantine_db')
    result = hook.get_first("""
        SELECT 
            CAST(COUNT(CASE WHEN Status = 0 THEN 1 END) AS FLOAT) / 
            NULLIF(COUNT(*), 0) * 100 as QuarantineRate
        FROM quarantine.Records
        WHERE CreatedAt > DATEADD(hour, -24, GETUTCDATE())
    """)
    
    quarantine_rate = result[0] if result else 0
    if quarantine_rate > 10:  # 10% threshold
        raise ValueError(f"Quarantine rate {quarantine_rate}% exceeds threshold")
    return True

with DAG(
    dag_id='migration_master',
    description='Master orchestration for data migration',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['migration', 'orchestration'],
) as dag:
    
    # =========================================================================
    # PHASE 1: Reference Data (Tier 3)
    # =========================================================================
    with TaskGroup('phase1_reference') as phase1:
        trigger_reference = TriggerDagRunOperator(
            task_id='trigger_reference_data',
            trigger_dag_id='migrate_reference_data',
            wait_for_completion=True,
            poke_interval=60,
        )
    
    # =========================================================================
    # PHASE 2: Core Entities (Tier 2)
    # =========================================================================
    with TaskGroup('phase2_core') as phase2:
        for entity in TIER2_ENTITIES:
            TriggerDagRunOperator(
                task_id=f'trigger_{entity}',
                trigger_dag_id=f'migrate_{entity}',
                wait_for_completion=True,
                poke_interval=120,
            )
    
    # Quality gate between phases
    quality_check_phase2 = PythonOperator(
        task_id='quality_check_phase2',
        python_callable=check_quarantine_threshold,
    )
    
    # =========================================================================
    # PHASE 3: High Volume (Tier 1)
    # =========================================================================
    with TaskGroup('phase3_high_volume') as phase3:
        for entity in TIER1_ENTITIES:
            TriggerDagRunOperator(
                task_id=f'trigger_{entity}',
                trigger_dag_id=f'migrate_{entity}',
                wait_for_completion=True,
                poke_interval=300,
            )
    
    # =========================================================================
    # PHASE 4: Quarantine Processing
    # =========================================================================
    process_quarantine = TriggerDagRunOperator(
        task_id='process_quarantine',
        trigger_dag_id='quarantine_correction',
        wait_for_completion=False,
    )
    
    # =========================================================================
    # PHASE 5: Final Report
    # =========================================================================
    generate_report = BashOperator(
        task_id='generate_migration_report',
        bash_command='/opt/migrator/bin/migrator report --format=html --output=/reports/',
    )
    
    # Dependencies
    phase1 >> phase2 >> quality_check_phase2 >> phase3 >> process_quarantine >> generate_report
```

---

## Airflow Pool Configuration

```python
# Configure via Airflow UI: Admin > Pools
# Or via CLI: airflow pools set <name> <slots> <description>

POOLS = {
    'tier1_extraction_pool': {
        'slots': 8,
        'description': 'Controls concurrent Tier 1 chunk extractions'
    },
    'tier2_extraction_pool': {
        'slots': 12,
        'description': 'Controls concurrent Tier 2 extractions'
    },
    'tier3_pool': {
        'slots': 20,
        'description': 'Controls concurrent Tier 3 operations'
    },
    'validation_pool': {
        'slots': 6,
        'description': 'Controls concurrent validation tasks'
    },
    'transform_pool': {
        'slots': 8,
        'description': 'Controls concurrent transform tasks'
    },
    'load_pool': {
        'slots': 4,
        'description': 'Controls concurrent load tasks (DB limited)'
    },
}

# Set pools via Airflow CLI
for pool_name, config in POOLS.items():
    # airflow pools set tier1_extraction_pool 8 "Controls concurrent Tier 1 chunk extractions"
    pass
```

---

## Airflow Variables

```python
# Configure via Airflow UI: Admin > Variables
# Or via CLI: airflow variables set <key> <value>

VARIABLES = {
    'migration_batch_size_tier1': '50000',
    'migration_batch_size_tier2': '10000',
    'migration_parallelism_tier1': '6',
    'migration_parallelism_tier2': '4',
    'migration_quarantine_threshold': '10',  # percent
    'migration_notify_email': 'data-team@company.com',
    'migrator_binary_path': '/opt/migrator/bin/migrator',
}
```

---

## DAG Summary

| DAG | Tier | Tasks | Pool | Trigger |
|-----|------|-------|------|---------|
| `migrate_transactions` | 1 | 10 chunks + 5 stages | tier1_extraction_pool | Manual |
| `migrate_audit_logs` | 1 | 10 chunks + 5 stages | tier1_extraction_pool | Manual |
| `migrate_accounts` | 2 | 5 stages | tier2_extraction_pool | Manual |
| `migrate_customers` | 2 | 5 stages | tier2_extraction_pool | Manual |
| `migrate_reference_data` | 3 | ~15 grouped | tier3_pool | Manual |
| `migration_master` | - | Orchestration | - | Manual |
| `quarantine_correction` | - | Correction flow | - | Triggered |

**Total Extraction Tasks**: ~250 (manageable)
