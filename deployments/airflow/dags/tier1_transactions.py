"""
Tier 1 Migration DAG: transactions
High-volume table (300M+ rows) with chunked partition extraction.

Each chunk represents 6 months of data and runs as a separate Airflow task,
allowing granular retry and progress visibility.
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta

# =============================================================================
# CONFIGURATION
# =============================================================================

ENTITY = 'transactions'
MIGRATOR_BIN = '/opt/migrator/bin/migrator'

# Chunk configuration
CHUNK_MONTHS = 6
START_DATE = datetime(2020, 1, 1)
END_DATE = datetime(2025, 1, 1)

# Extraction settings
BATCH_SIZE = 50000
PARALLELISM = 6  # Goroutines per chunk


def generate_chunks():
    """Generate 6-month chunks for the extraction period."""
    chunks = []
    current = START_DATE
    idx = 0
    
    while current < END_DATE:
        chunk_end = current + relativedelta(months=CHUNK_MONTHS)
        if chunk_end > END_DATE:
            chunk_end = END_DATE
        
        # Create label like "2020-01_2020-06"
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


CHUNKS = generate_chunks()

# =============================================================================
# DAG DEFINITION
# =============================================================================

default_args = {
    'owner': 'data-migration',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
    'email_on_failure': True,
    'email_on_retry': False,
}

with DAG(
    dag_id=f'migrate_{ENTITY}',
    default_args=default_args,
    description=f'Tier 1 migration for {ENTITY} with chunked partitions',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_tasks=4,
    concurrency=4,
    tags=['migration', 'tier1', ENTITY],
    doc_md=f"""
    ## {ENTITY.title()} Migration
    
    **Tier**: 1 (High Volume)  
    **Estimated Rows**: 300M+  
    **Strategy**: Chunked Partitions  
    **Chunks**: {len(CHUNKS)} ({CHUNK_MONTHS} months each)
    
    ### How It Works
    
    1. **Extract**: {len(CHUNKS)} parallel chunk tasks extract data by date range
    2. **Validate**: Single task validates all extracted records
    3. **Transform**: Maps valid records to target schema
    4. **Load**: Bulk inserts to target database
    5. **Cleanup**: Removes staging data (retains 7 days)
    
    ### Retry Behavior
    
    - Each chunk can be retried independently
    - Failed chunks don't affect completed chunks
    - Checkpointing within chunks for resumability
    
    ### Resource Usage
    
    - Pool: `tier1_extraction_pool` (max 8 slots shared)
    - Each chunk uses {PARALLELISM} internal goroutines
    """,
) as dag:
    
    # =========================================================================
    # EXTRACT PHASE: Chunked Partition Tasks
    # =========================================================================
    
    with TaskGroup(
        'extract',
        tooltip=f'Parallel extraction of {len(CHUNKS)} chunks'
    ) as extract_group:
        
        for chunk in CHUNKS:
            BashOperator(
                task_id=f"chunk_{chunk['index']:02d}_{chunk['label']}",
                bash_command=f"""
                    {MIGRATOR_BIN} extract \\
                        --entity={ENTITY} \\
                        --start-date="{chunk['start']}" \\
                        --end-date="{chunk['end']}" \\
                        --batch-size={BATCH_SIZE} \\
                        --parallelism={PARALLELISM}
                """,
                pool='tier1_extraction_pool',
                execution_timeout=timedelta(hours=2),
                doc_md=f"""
                **Chunk {chunk['index']}**: {chunk['label']}
                
                - Start: {chunk['start']}
                - End: {chunk['end']}
                - Expected: ~30M rows
                """,
            )
    
    # =========================================================================
    # VALIDATE PHASE
    # =========================================================================
    
    validate = BashOperator(
        task_id='validate',
        bash_command=f'{MIGRATOR_BIN} validate --entity={ENTITY}',
        pool='validation_pool',
        execution_timeout=timedelta(hours=8),
        doc_md="""
        Validates all extracted records against:
        - Schema rules (types, formats, required fields)
        - Business rules (constraints, consistency)
        - Referential integrity (foreign keys)
        
        Invalid records are moved to quarantine.
        """,
    )
    
    # =========================================================================
    # QUARANTINE NOTIFICATION
    # =========================================================================
    
    notify_quarantine = BashOperator(
        task_id='notify_quarantine',
        bash_command=f'{MIGRATOR_BIN} notify --entity={ENTITY} --type=quarantine',
        doc_md='Sends notification if quarantine records exceed threshold.',
    )
    
    # =========================================================================
    # TRANSFORM PHASE
    # =========================================================================
    
    transform = BashOperator(
        task_id='transform',
        bash_command=f'{MIGRATOR_BIN} transform --entity={ENTITY}',
        pool='transform_pool',
        execution_timeout=timedelta(hours=4),
        doc_md='Transforms valid records to target schema format.',
    )
    
    # =========================================================================
    # LOAD PHASE
    # =========================================================================
    
    load = BashOperator(
        task_id='load',
        bash_command=f'{MIGRATOR_BIN} load --entity={ENTITY} --use-tablock',
        pool='load_pool',
        execution_timeout=timedelta(hours=4),
        doc_md='Bulk loads transformed records to target database.',
    )
    
    # =========================================================================
    # CLEANUP PHASE
    # =========================================================================
    
    cleanup = BashOperator(
        task_id='cleanup',
        bash_command=f'{MIGRATOR_BIN} cleanup --entity={ENTITY} --retain-days=7',
        doc_md='Cleans up staging tables, retaining 7 days for debugging.',
    )
    
    # =========================================================================
    # TASK DEPENDENCIES
    # =========================================================================
    
    extract_group >> validate >> notify_quarantine >> transform >> load >> cleanup
