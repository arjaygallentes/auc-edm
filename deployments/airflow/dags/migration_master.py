"""
Master Orchestration DAG for Data Migration

Orchestrates the entire migration process across all tiers:
1. Phase 1: Tier 3 (Reference Data) - Must complete first
2. Phase 2: Tier 2 (Core Entities) - Depends on reference data
3. Phase 3: Tier 1 (High Volume) - Depends on core entities
4. Phase 4: Quarantine Processing
5. Phase 5: Final Report
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from datetime import datetime, timedelta

# =============================================================================
# ENTITY CONFIGURATION
# =============================================================================

# Tier 3: Reference data (no dependencies, run first)
TIER3_ENTITIES = [
    'branches', 'regions', 'countries', 'currencies',
    'status_codes', 'account_types', 'customer_types',
    'payment_methods', 'product_categories', 'products',
]

# Tier 2: Core entities (depend on reference data)
TIER2_ENTITIES = [
    'customers',
    'accounts',
    'orders',
    'payments',
]

# Tier 1: High volume (depend on core entities)
TIER1_ENTITIES = [
    'transactions',
    'audit_logs',
    'transaction_details',
]

# =============================================================================
# QUALITY CHECKS
# =============================================================================

def check_quarantine_rate(**context):
    """
    Check if quarantine rate is within acceptable threshold.
    Fails the task if rate exceeds 10%.
    """
    hook = MsSqlHook(mssql_conn_id='quarantine_db')
    
    result = hook.get_first("""
        SELECT 
            COUNT(*) as TotalRecords,
            COUNT(CASE WHEN Status = 0 THEN 1 END) as PendingQuarantine,
            CAST(COUNT(CASE WHEN Status = 0 THEN 1 END) AS FLOAT) / 
                NULLIF(COUNT(*), 0) * 100 as QuarantineRate
        FROM quarantine.Records
        WHERE CreatedAt > DATEADD(hour, -24, GETUTCDATE())
    """)
    
    if result:
        total, pending, rate = result
        print(f"Total Records: {total}")
        print(f"Pending Quarantine: {pending}")
        print(f"Quarantine Rate: {rate:.2f}%")
        
        if rate and rate > 10:
            raise ValueError(
                f"Quarantine rate {rate:.2f}% exceeds 10% threshold. "
                f"Review quarantine records before proceeding."
            )
    
    return True


def check_tier_completion(tier, **context):
    """
    Verify all entities in a tier completed successfully.
    """
    from airflow.models import DagRun
    
    if tier == 3:
        entities = TIER3_ENTITIES
    elif tier == 2:
        entities = TIER2_ENTITIES
    else:
        entities = TIER1_ENTITIES
    
    failed = []
    for entity in entities:
        dag_id = f'migrate_{entity}'
        # Check last run status
        last_run = DagRun.find(dag_id=dag_id, state='success')
        if not last_run:
            failed.append(entity)
    
    if failed:
        raise ValueError(f"Following entities did not complete: {failed}")
    
    return True


# =============================================================================
# DAG DEFINITION
# =============================================================================

default_args = {
    'owner': 'data-migration',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
    'email': ['data-team@company.com'],
}

with DAG(
    dag_id='migration_master',
    default_args=default_args,
    description='Master orchestration for complete data migration',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['migration', 'orchestration', 'master'],
    doc_md="""
    ## Migration Master Orchestration
    
    This DAG orchestrates the complete data migration process.
    
    ### Phases
    
    1. **Phase 1 (Tier 3)**: Reference data tables (~15 tables)
    2. **Quality Gate**: Check quarantine rate
    3. **Phase 2 (Tier 2)**: Core entity tables (~50 tables)
    4. **Quality Gate**: Check quarantine rate
    5. **Phase 3 (Tier 1)**: High volume tables (~10 tables)
    6. **Phase 4**: Trigger quarantine correction workflow
    7. **Phase 5**: Generate migration report
    
    ### Estimated Duration
    
    - Phase 1: ~1 hour
    - Phase 2: ~4 hours
    - Phase 3: ~12 hours
    - Total: ~18 hours
    
    ### Usage
    
    Trigger manually when ready to start migration.
    Monitor progress in Airflow UI.
    """,
) as dag:
    
    # =========================================================================
    # PHASE 1: TIER 3 - REFERENCE DATA
    # =========================================================================
    
    with TaskGroup(
        'phase1_reference_data',
        tooltip='Migrate reference/lookup tables first'
    ) as phase1:
        
        for entity in TIER3_ENTITIES:
            TriggerDagRunOperator(
                task_id=f'migrate_{entity}',
                trigger_dag_id=f'migrate_{entity}',
                wait_for_completion=True,
                poke_interval=30,
                execution_timeout=timedelta(hours=1),
            )
    
    # =========================================================================
    # QUALITY GATE 1
    # =========================================================================
    
    quality_check_1 = PythonOperator(
        task_id='quality_check_after_tier3',
        python_callable=check_quarantine_rate,
        doc_md='Verify quarantine rate is acceptable before proceeding',
    )
    
    # =========================================================================
    # PHASE 2: TIER 2 - CORE ENTITIES
    # =========================================================================
    
    with TaskGroup(
        'phase2_core_entities',
        tooltip='Migrate core business entities'
    ) as phase2:
        
        for entity in TIER2_ENTITIES:
            TriggerDagRunOperator(
                task_id=f'migrate_{entity}',
                trigger_dag_id=f'migrate_{entity}',
                wait_for_completion=True,
                poke_interval=60,
                execution_timeout=timedelta(hours=4),
            )
    
    # =========================================================================
    # QUALITY GATE 2
    # =========================================================================
    
    quality_check_2 = PythonOperator(
        task_id='quality_check_after_tier2',
        python_callable=check_quarantine_rate,
        doc_md='Verify quarantine rate before high-volume migration',
    )
    
    # =========================================================================
    # PHASE 3: TIER 1 - HIGH VOLUME
    # =========================================================================
    
    with TaskGroup(
        'phase3_high_volume',
        tooltip='Migrate high-volume transactional tables'
    ) as phase3:
        
        for entity in TIER1_ENTITIES:
            TriggerDagRunOperator(
                task_id=f'migrate_{entity}',
                trigger_dag_id=f'migrate_{entity}',
                wait_for_completion=True,
                poke_interval=300,  # Check every 5 minutes
                execution_timeout=timedelta(hours=24),
            )
    
    # =========================================================================
    # PHASE 4: QUARANTINE PROCESSING
    # =========================================================================
    
    trigger_quarantine = TriggerDagRunOperator(
        task_id='trigger_quarantine_processing',
        trigger_dag_id='quarantine_correction',
        wait_for_completion=False,  # Don't block, runs async
        doc_md='Trigger quarantine correction workflow',
    )
    
    # =========================================================================
    # PHASE 5: FINAL REPORT
    # =========================================================================
    
    generate_report = BashOperator(
        task_id='generate_migration_report',
        bash_command="""
            /opt/migrator/bin/migrator report \\
                --format=html \\
                --output=/reports/migration_$(date +%Y%m%d_%H%M%S).html
        """,
        doc_md='Generate comprehensive migration report',
    )
    
    send_notification = BashOperator(
        task_id='send_completion_notification',
        bash_command="""
            /opt/migrator/bin/migrator notify \\
                --type=completion \\
                --include-stats
        """,
        doc_md='Send migration completion notification',
    )
    
    # =========================================================================
    # TASK DEPENDENCIES
    # =========================================================================
    
    (
        phase1 
        >> quality_check_1 
        >> phase2 
        >> quality_check_2 
        >> phase3 
        >> trigger_quarantine 
        >> generate_report 
        >> send_notification
    )
