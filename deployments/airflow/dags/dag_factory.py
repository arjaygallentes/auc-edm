"""
DAG Factory for Data Migration

Dynamically generates Airflow DAGs based on entity configuration.
Supports tiered approach:
- Tier 1: Chunked partition tasks (>100M rows)
- Tier 2: Single task with internal parallelism (1M-100M rows)
- Tier 3: Full load (< 1M rows)
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import yaml
import os

# =============================================================================
# CONFIGURATION
# =============================================================================

MIGRATOR_BIN = os.getenv('MIGRATOR_BIN', '/opt/migrator/bin/migrator')
CONFIG_PATH = os.getenv('MIGRATION_CONFIG', '/opt/airflow/configs/entities.yaml')

# Tier-specific settings
TIER_CONFIG = {
    1: {
        'chunk_months': 6,
        'extraction_pool': 'tier1_extraction_pool',
        'max_active_tasks': 4,
        'extract_timeout_hours': 2,
        'validate_timeout_hours': 8,
        'transform_timeout_hours': 4,
        'load_timeout_hours': 4,
    },
    2: {
        'extraction_pool': 'tier2_extraction_pool',
        'max_active_tasks': 2,
        'extract_timeout_hours': 2,
        'validate_timeout_hours': 2,
        'transform_timeout_hours': 1,
        'load_timeout_hours': 1,
    },
    3: {
        'extraction_pool': 'tier3_pool',
        'max_active_tasks': 1,
        'extract_timeout_hours': 1,
        'validate_timeout_hours': 0.5,
        'transform_timeout_hours': 0.5,
        'load_timeout_hours': 0.5,
    },
}

DEFAULT_ARGS = {
    'owner': 'data-migration',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
}


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def load_entity_config():
    """Load entity configuration from YAML file."""
    if not os.path.exists(CONFIG_PATH):
        return {'entities': []}
    
    with open(CONFIG_PATH, 'r') as f:
        return yaml.safe_load(f)


def generate_chunks(start_year, end_year, chunk_months):
    """Generate date range chunks for Tier 1 extraction."""
    chunks = []
    current = datetime(start_year, 1, 1)
    end = datetime(end_year, 1, 1)
    idx = 0
    
    while current < end:
        chunk_end = current + relativedelta(months=chunk_months)
        if chunk_end > end:
            chunk_end = end
        
        end_label = (chunk_end - timedelta(days=1)).strftime('%Y-%m')
        
        chunks.append({
            'index': idx,
            'start': current.strftime('%Y-%m-%d'),
            'end': chunk_end.strftime('%Y-%m-%d'),
            'label': f"{current.strftime('%Y-%m')}_{end_label}"
        })
        
        current = chunk_end
        idx += 1
    
    return chunks


# =============================================================================
# DAG GENERATORS
# =============================================================================

def create_tier1_dag(entity):
    """Create DAG for Tier 1 (high volume) entity with chunked partitions."""
    
    entity_name = entity['name']
    tier_cfg = TIER_CONFIG[1]
    
    # Generate chunks
    chunks = generate_chunks(
        start_year=entity.get('start_year', 2020),
        end_year=entity.get('end_year', 2025),
        chunk_months=tier_cfg['chunk_months']
    )
    
    # Extract settings
    batch_size = entity.get('config', {}).get('extract', {}).get('batch_size', 50000)
    parallelism = entity.get('config', {}).get('extract', {}).get('parallelism', 6)
    
    dag = DAG(
        dag_id=f'migrate_{entity_name}',
        default_args=DEFAULT_ARGS,
        description=f'Tier 1 migration for {entity_name}',
        schedule_interval=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        max_active_tasks=tier_cfg['max_active_tasks'],
        tags=['migration', 'tier1', entity_name],
    )
    
    with dag:
        # Extract task group with chunks
        with TaskGroup('extract') as extract_group:
            for chunk in chunks:
                BashOperator(
                    task_id=f"chunk_{chunk['index']:02d}_{chunk['label']}",
                    bash_command=f"""
                        {MIGRATOR_BIN} extract \\
                            --entity={entity_name} \\
                            --start-date="{chunk['start']}" \\
                            --end-date="{chunk['end']}" \\
                            --batch-size={batch_size} \\
                            --parallelism={parallelism}
                    """,
                    pool=tier_cfg['extraction_pool'],
                    execution_timeout=timedelta(hours=tier_cfg['extract_timeout_hours']),
                )
        
        validate = BashOperator(
            task_id='validate',
            bash_command=f'{MIGRATOR_BIN} validate --entity={entity_name}',
            pool='validation_pool',
            execution_timeout=timedelta(hours=tier_cfg['validate_timeout_hours']),
        )
        
        notify = BashOperator(
            task_id='notify_quarantine',
            bash_command=f'{MIGRATOR_BIN} notify --entity={entity_name} --type=quarantine',
        )
        
        transform = BashOperator(
            task_id='transform',
            bash_command=f'{MIGRATOR_BIN} transform --entity={entity_name}',
            pool='transform_pool',
            execution_timeout=timedelta(hours=tier_cfg['transform_timeout_hours']),
        )
        
        load = BashOperator(
            task_id='load',
            bash_command=f'{MIGRATOR_BIN} load --entity={entity_name} --use-tablock',
            pool='load_pool',
            execution_timeout=timedelta(hours=tier_cfg['load_timeout_hours']),
        )
        
        cleanup = BashOperator(
            task_id='cleanup',
            bash_command=f'{MIGRATOR_BIN} cleanup --entity={entity_name}',
        )
        
        extract_group >> validate >> notify >> transform >> load >> cleanup
    
    return dag


def create_tier2_dag(entity):
    """Create DAG for Tier 2 (medium volume) entity with single extract task."""
    
    entity_name = entity['name']
    tier_cfg = TIER_CONFIG[2]
    
    batch_size = entity.get('config', {}).get('extract', {}).get('batch_size', 10000)
    parallelism = entity.get('config', {}).get('extract', {}).get('parallelism', 4)
    
    dag = DAG(
        dag_id=f'migrate_{entity_name}',
        default_args=DEFAULT_ARGS,
        description=f'Tier 2 migration for {entity_name}',
        schedule_interval=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        max_active_tasks=tier_cfg['max_active_tasks'],
        tags=['migration', 'tier2', entity_name],
    )
    
    with dag:
        extract = BashOperator(
            task_id='extract',
            bash_command=f"""
                {MIGRATOR_BIN} extract \\
                    --entity={entity_name} \\
                    --batch-size={batch_size} \\
                    --parallelism={parallelism}
            """,
            pool=tier_cfg['extraction_pool'],
            execution_timeout=timedelta(hours=tier_cfg['extract_timeout_hours']),
        )
        
        validate = BashOperator(
            task_id='validate',
            bash_command=f'{MIGRATOR_BIN} validate --entity={entity_name}',
            execution_timeout=timedelta(hours=tier_cfg['validate_timeout_hours']),
        )
        
        transform = BashOperator(
            task_id='transform',
            bash_command=f'{MIGRATOR_BIN} transform --entity={entity_name}',
            execution_timeout=timedelta(hours=tier_cfg['transform_timeout_hours']),
        )
        
        load = BashOperator(
            task_id='load',
            bash_command=f'{MIGRATOR_BIN} load --entity={entity_name}',
            execution_timeout=timedelta(hours=tier_cfg['load_timeout_hours']),
        )
        
        cleanup = BashOperator(
            task_id='cleanup',
            bash_command=f'{MIGRATOR_BIN} cleanup --entity={entity_name}',
        )
        
        extract >> validate >> transform >> load >> cleanup
    
    return dag


def create_tier3_dag(entity):
    """Create DAG for Tier 3 (low volume) entity with full load."""
    
    entity_name = entity['name']
    tier_cfg = TIER_CONFIG[3]
    
    dag = DAG(
        dag_id=f'migrate_{entity_name}',
        default_args=DEFAULT_ARGS,
        description=f'Tier 3 migration for {entity_name}',
        schedule_interval=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=['migration', 'tier3', entity_name],
    )
    
    with dag:
        # Combined extract-validate-transform-load for small tables
        migrate = BashOperator(
            task_id='migrate',
            bash_command=f"""
                {MIGRATOR_BIN} extract --entity={entity_name} && \\
                {MIGRATOR_BIN} validate --entity={entity_name} && \\
                {MIGRATOR_BIN} transform --entity={entity_name} && \\
                {MIGRATOR_BIN} load --entity={entity_name}
            """,
            pool=tier_cfg['extraction_pool'],
            execution_timeout=timedelta(hours=1),
        )
        
        cleanup = BashOperator(
            task_id='cleanup',
            bash_command=f'{MIGRATOR_BIN} cleanup --entity={entity_name}',
        )
        
        migrate >> cleanup
    
    return dag


# =============================================================================
# DAG GENERATION
# =============================================================================

def generate_dags():
    """Generate DAGs for all entities based on tier."""
    
    config = load_entity_config()
    dags = {}
    
    for entity in config.get('entities', []):
        tier = entity.get('tier', 3)
        entity_name = entity['name']
        
        try:
            if tier == 1:
                dags[f'migrate_{entity_name}'] = create_tier1_dag(entity)
            elif tier == 2:
                dags[f'migrate_{entity_name}'] = create_tier2_dag(entity)
            else:
                dags[f'migrate_{entity_name}'] = create_tier3_dag(entity)
        except Exception as e:
            print(f"Error creating DAG for {entity_name}: {e}")
    
    return dags


# Generate and register DAGs
generated_dags = generate_dags()
for dag_id, dag in generated_dags.items():
    globals()[dag_id] = dag
