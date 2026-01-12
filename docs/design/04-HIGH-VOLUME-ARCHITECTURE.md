# High-Volume Architecture - Data Migration at Scale

## Overview

This document describes the architecture for migrating **500+ tables** with some containing **300M+ records**.

---

## Tiered Processing Model

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         TIERED PROCESSING MODEL                                  │
└─────────────────────────────────────────────────────────────────────────────────┘

                              ENTITY REGISTRY
                             ┌─────────────────┐
                             │ • 500+ tables   │
                             │ • Row estimates │
                             │ • Tier config   │
                             │ • Dependencies  │
                             └────────┬────────┘
                                      │
            ┌─────────────────────────┼─────────────────────────┐
            │                         │                         │
            ▼                         ▼                         ▼
    ┌───────────────┐        ┌───────────────┐        ┌───────────────┐
    │   TIER 1      │        │   TIER 2      │        │   TIER 3      │
    │  HIGH VOLUME  │        │ MEDIUM VOLUME │        │  LOW VOLUME   │
    │  (>100M rows) │        │ (1M-100M)     │        │  (<1M rows)   │
    │               │        │               │        │               │
    │ Examples:     │        │ Examples:     │        │ Examples:     │
    │ • transactions│        │ • accounts    │        │ • branches    │
    │ • audit_logs  │        │ • customers   │        │ • currencies  │
    │ • events      │        │ • orders      │        │ • status_codes│
    └───────┬───────┘        └───────┬───────┘        └───────┬───────┘
            │                        │                        │
            │                        │                        │
    ┌───────▼───────┐        ┌───────▼───────┐        ┌───────▼───────┐
    │   STRATEGY    │        │   STRATEGY    │        │   STRATEGY    │
    │               │        │               │        │               │
    │ • Partitioned │        │ • Cursor-based│        │ • Full load   │
    │   parallel    │        │   batching    │        │ • Single batch│
    │ • 8-12 workers│        │ • 4 workers   │        │ • 1-2 workers │
    │ • Streaming   │        │ • Checkpoints │        │ • In-memory   │
    └───────────────┘        └───────────────┘        └───────────────┘
```

---

## Tier Specifications

### Tier 1: High Volume (>100M rows)

```yaml
# Example: transactions table (300M rows)
entity: transactions
tier: 1
estimated_rows: 350000000
config:
  extract:
    strategy: partition_parallel
    partition_column: transaction_date
    partition_interval: "1 month"    # 60 partitions for 5 years
    batch_size: 50000
    parallelism: 8
  validate:
    strategy: streaming
    buffer_size: 10000
  load:
    strategy: bulk_insert
    batch_size: 50000
    use_tablock: true
```

**Processing Flow:**
```
┌─────────────────────────────────────────────────────────────────┐
│                   TIER 1 PARALLEL EXTRACTION                     │
└─────────────────────────────────────────────────────────────────┘

   transactions (300M rows, partitioned by date)
   ┌─────────────────────────────────────────────────────────────┐
   │ 2020-01 │ 2020-02 │ 2020-03 │ ... │ 2024-11 │ 2024-12 │    │
   └────┬────┴────┬────┴────┬────┴─────┴────┬────┴────┬────┘    │
        │         │         │               │         │          │
        ▼         ▼         ▼               ▼         ▼          │
   ┌────────┐┌────────┐┌────────┐     ┌────────┐┌────────┐       │
   │Worker 1││Worker 2││Worker 3│ ... │Worker 7││Worker 8│       │
   └────┬───┘└────┬───┘└────┬───┘     └────┬───┘└────┬───┘       │
        │         │         │               │         │          │
        └─────────┴─────────┴───────┬───────┴─────────┘          │
                                    │                             │
                                    ▼                             │
                           ┌─────────────┐                        │
                           │   STAGING   │                        │
                           │   (Merged)  │                        │
                           └─────────────┘                        │
```

### Tier 2: Medium Volume (1M-100M rows)

```yaml
# Example: accounts table (15M rows)
entity: accounts
tier: 2
estimated_rows: 15000000
config:
  extract:
    strategy: cursor_batch
    order_column: account_id
    batch_size: 10000
    parallelism: 4
  validate:
    strategy: batch
    batch_size: 5000
  load:
    strategy: upsert
    batch_size: 10000
```

### Tier 3: Low Volume (<1M rows)

```yaml
# Example: branches table (500 rows)
entity: branches
tier: 3
estimated_rows: 500
config:
  extract:
    strategy: full_load
    batch_size: 1000
  validate:
    strategy: in_memory
  load:
    strategy: merge
```

---

## Database Architecture

### Partitioned Quarantine Schema

```sql
-- Partition function by entity type
CREATE PARTITION FUNCTION pf_QuarantineByEntity (VARCHAR(100))
AS RANGE LEFT FOR VALUES (
    'accounts', 'audit_logs', 'customers', 'events', 
    'orders', 'payments', 'transactions'
    -- Add more as needed
);

CREATE PARTITION SCHEME ps_QuarantineByEntity
AS PARTITION pf_QuarantineByEntity
TO (
    [FG_Accounts], [FG_AuditLogs], [FG_Customers], [FG_Events],
    [FG_Orders], [FG_Payments], [FG_Transactions], [FG_Default]
);

-- Main quarantine table
CREATE TABLE quarantine.Records (
    QuarantineID UNIQUEIDENTIFIER DEFAULT NEWID(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    EntityType VARCHAR(100) NOT NULL,
    SourceID VARCHAR(100) NOT NULL,
    RawData VARBINARY(MAX) NOT NULL,         -- Compressed
    CorrectedData VARBINARY(MAX),
    ErrorCodes VARCHAR(500),                  -- Denormalized for filtering
    ErrorCount TINYINT,
    Status TINYINT NOT NULL DEFAULT 0,
    Severity TINYINT DEFAULT 1,
    AttemptCount TINYINT DEFAULT 1,
    CreatedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    UpdatedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    CorrectedBy VARCHAR(100),
    
    CONSTRAINT PK_Quarantine PRIMARY KEY (EntityType, QuarantineID),
    INDEX IX_Status (EntityType, Status, CreatedAt),
    INDEX IX_BatchID (BatchID, EntityType)
) ON ps_QuarantineByEntity(EntityType);

-- Columnstore for analytics
CREATE NONCLUSTERED COLUMNSTORE INDEX IX_Analytics
ON quarantine.Records (EntityType, Status, ErrorCount, Severity, CreatedAt);
```

### Staging Tables (Per Entity)

```sql
-- High-volume staging with minimal logging
CREATE TABLE staging.Transactions (
    StagingID BIGINT IDENTITY(1,1),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    SourceID VARCHAR(50) NOT NULL,
    RawData VARBINARY(MAX) NOT NULL,
    ProcessingStatus TINYINT DEFAULT 0,
    ExtractedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    
    CONSTRAINT PK_Staging_Trans PRIMARY KEY CLUSTERED (StagingID)
) WITH (DATA_COMPRESSION = PAGE);

-- Partitioned for very large tables
CREATE PARTITION FUNCTION pf_StagingByBatch (UNIQUEIDENTIFIER)
AS RANGE LEFT FOR VALUES (); -- Dynamic partitions per batch

CREATE TABLE staging.AuditLogs (
    -- Similar structure, partitioned by BatchID
) ON ps_StagingByBatch(BatchID);
```

---

## Processing Pipeline

### Extraction Strategies

```go
// internal/migration/extractor_factory.go

type ExtractorFactory struct {
    db     *sql.DB
    config *Config
}

func (f *ExtractorFactory) CreateExtractor(entity EntityConfig) Extractor {
    switch entity.Tier {
    case 1:
        return &ParallelPartitionExtractor{
            db:          f.db,
            entity:      entity,
            parallelism: entity.Config.Extract.Parallelism,
        }
    case 2:
        return &CursorBatchExtractor{
            db:        f.db,
            entity:    entity,
            batchSize: entity.Config.Extract.BatchSize,
        }
    case 3:
        return &FullLoadExtractor{
            db:     f.db,
            entity: entity,
        }
    default:
        return &CursorBatchExtractor{db: f.db, entity: entity}
    }
}
```

### Parallel Partition Extractor (Tier 1)

```go
// internal/migration/parallel_extractor.go

type ParallelPartitionExtractor struct {
    db          *sql.DB
    staging     StagingRepository
    entity      EntityConfig
    parallelism int
}

func (e *ParallelPartitionExtractor) Extract(ctx context.Context, batchID uuid.UUID) error {
    partitions := e.generatePartitions()
    
    g, ctx := errgroup.WithContext(ctx)
    g.SetLimit(e.parallelism)
    
    for _, p := range partitions {
        partition := p
        g.Go(func() error {
            return e.extractPartition(ctx, batchID, partition)
        })
    }
    
    return g.Wait()
}

func (e *ParallelPartitionExtractor) generatePartitions() []Partition {
    var partitions []Partition
    
    col := e.entity.Config.Extract.PartitionColumn
    interval := e.entity.Config.Extract.PartitionInterval
    
    // Generate monthly partitions for date-based
    start := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
    end := time.Now()
    
    for current := start; current.Before(end); current = current.AddDate(0, 1, 0) {
        partitions = append(partitions, Partition{
            Column: col,
            Start:  current,
            End:    current.AddDate(0, 1, 0),
        })
    }
    
    return partitions
}

func (e *ParallelPartitionExtractor) extractPartition(ctx context.Context, batchID uuid.UUID, p Partition) error {
    query := fmt.Sprintf(`
        SELECT %s as SourceID, (SELECT * FROM %s t2 WHERE t2.%s = t1.%s FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) as RawData
        FROM %s t1
        WHERE %s >= @start AND %s < @end
    `, e.entity.PrimaryKey, e.entity.Name, e.entity.PrimaryKey, e.entity.PrimaryKey,
       e.entity.Name, p.Column, p.Column)
    
    rows, err := e.db.QueryContext(ctx, query,
        sql.Named("start", p.Start),
        sql.Named("end", p.End),
    )
    if err != nil {
        return err
    }
    defer rows.Close()
    
    batch := make([]StagingRecord, 0, e.entity.Config.Extract.BatchSize)
    
    for rows.Next() {
        var sourceID string
        var rawData []byte
        
        if err := rows.Scan(&sourceID, &rawData); err != nil {
            return err
        }
        
        // Compress JSON
        compressed, _ := compress(rawData)
        
        batch = append(batch, StagingRecord{
            BatchID:  batchID,
            SourceID: sourceID,
            RawData:  compressed,
        })
        
        if len(batch) >= e.entity.Config.Extract.BatchSize {
            if err := e.staging.BulkInsert(ctx, e.entity.Name, batch); err != nil {
                return err
            }
            batch = batch[:0]
        }
    }
    
    if len(batch) > 0 {
        return e.staging.BulkInsert(ctx, e.entity.Name, batch)
    }
    
    return nil
}
```

### Streaming Validator (Memory Efficient)

```go
// internal/migration/streaming_validator.go

type StreamingValidator struct {
    staging    StagingRepository
    quarantine QuarantineRepository
    rules      RuleEngine
    metrics    *Metrics
}

func (v *StreamingValidator) Validate(ctx context.Context, entity EntityConfig, batchID uuid.UUID) (*Stats, error) {
    stats := &Stats{}
    
    cursor, err := v.staging.OpenCursor(ctx, entity.Name, batchID, 10000)
    if err != nil {
        return nil, err
    }
    defer cursor.Close()
    
    validBatch := make([]uuid.UUID, 0, 10000)
    quarantineBatch := make([]QuarantineRecord, 0, 1000)
    
    for cursor.Next() {
        record := cursor.Record()
        stats.Total++
        
        // Decompress and validate
        data, _ := decompress(record.RawData)
        errors := v.rules.Execute(ctx, entity.Name, data)
        
        if len(errors) == 0 {
            stats.Valid++
            validBatch = append(validBatch, record.StagingID)
        } else {
            stats.Invalid++
            quarantineBatch = append(quarantineBatch, QuarantineRecord{
                EntityType: entity.Name,
                SourceID:   record.SourceID,
                RawData:    record.RawData, // Keep compressed
                ErrorCodes: extractErrorCodes(errors),
                ErrorCount: uint8(len(errors)),
                Status:     StatusPending,
            })
        }
        
        // Flush batches
        if len(validBatch) >= 10000 {
            v.staging.MarkValid(ctx, entity.Name, validBatch)
            validBatch = validBatch[:0]
        }
        if len(quarantineBatch) >= 1000 {
            v.quarantine.BulkInsert(ctx, quarantineBatch)
            quarantineBatch = quarantineBatch[:0]
        }
    }
    
    // Final flush
    if len(validBatch) > 0 {
        v.staging.MarkValid(ctx, entity.Name, validBatch)
    }
    if len(quarantineBatch) > 0 {
        v.quarantine.BulkInsert(ctx, quarantineBatch)
    }
    
    return stats, nil
}
```

---

## Airflow Orchestration

### Dynamic DAG Factory

```python
# dags/dag_factory.py

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta
import yaml

with open('/opt/airflow/configs/entities.yaml') as f:
    config = yaml.safe_load(f)

def create_dag(entity):
    tier = entity['tier']
    
    # Tier-specific configuration
    tier_config = {
        1: {'schedule': None, 'timeout': 24, 'pool': 'tier1_pool'},
        2: {'schedule': '0 2 * * *', 'timeout': 6, 'pool': 'tier2_pool'},
        3: {'schedule': '0 3 * * *', 'timeout': 1, 'pool': 'tier3_pool'},
    }[tier]
    
    dag = DAG(
        dag_id=f"migrate_{entity['name']}",
        schedule_interval=tier_config['schedule'],
        default_args={
            'retries': 3,
            'retry_delay': timedelta(minutes=5),
            'execution_timeout': timedelta(hours=tier_config['timeout']),
            'pool': tier_config['pool'],
        },
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=['migration', f"tier{tier}", entity['name']],
    )
    
    with dag:
        extract = BashOperator(
            task_id='extract',
            bash_command=f"migrator extract --entity={entity['name']}",
        )
        
        validate = BashOperator(
            task_id='validate',
            bash_command=f"migrator validate --entity={entity['name']}",
        )
        
        transform = BashOperator(
            task_id='transform',
            bash_command=f"migrator transform --entity={entity['name']}",
        )
        
        load = BashOperator(
            task_id='load',
            bash_command=f"migrator load --entity={entity['name']}",
        )
        
        extract >> validate >> transform >> load
    
    return dag

# Generate all DAGs
for entity in config['entities']:
    globals()[f"migrate_{entity['name']}"] = create_dag(entity)
```

### Master Orchestrator

```python
# dags/migration_master.py

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup

with DAG('migration_master', schedule_interval=None) as dag:
    
    # Phase 1: Reference data (Tier 3)
    with TaskGroup('phase1_reference') as phase1:
        for entity in ['branches', 'currencies', 'status_codes']:
            TriggerDagRunOperator(
                task_id=f'migrate_{entity}',
                trigger_dag_id=f'migrate_{entity}',
                wait_for_completion=True,
            )
    
    # Phase 2: Core entities (Tier 2)
    with TaskGroup('phase2_core') as phase2:
        for entity in ['customers', 'accounts', 'products']:
            TriggerDagRunOperator(
                task_id=f'migrate_{entity}',
                trigger_dag_id=f'migrate_{entity}',
                wait_for_completion=True,
            )
    
    # Phase 3: High volume (Tier 1)
    with TaskGroup('phase3_volume') as phase3:
        for entity in ['transactions', 'audit_logs', 'events']:
            TriggerDagRunOperator(
                task_id=f'migrate_{entity}',
                trigger_dag_id=f'migrate_{entity}',
                wait_for_completion=True,
            )
    
    phase1 >> phase2 >> phase3
```

---

## Performance Optimizations

### SQL Server Tuning

```sql
-- 1. Bulk insert hints
INSERT INTO staging.Transactions WITH (TABLOCK)
SELECT * FROM legacy.Transactions WHERE ...;

-- 2. Minimal logging
ALTER DATABASE MigrationDB SET RECOVERY SIMPLE;

-- 3. Disable indexes during load
ALTER INDEX ALL ON staging.Transactions DISABLE;
-- Load data
ALTER INDEX ALL ON staging.Transactions REBUILD;

-- 4. Batch deletes
DECLARE @BatchSize INT = 100000;
WHILE 1=1
BEGIN
    DELETE TOP (@BatchSize) FROM staging.Transactions
    WHERE ProcessingStatus = 2; -- Completed
    IF @@ROWCOUNT < @BatchSize BREAK;
END;

-- 5. Statistics update
UPDATE STATISTICS quarantine.Records WITH FULLSCAN;
```

### Go Performance

```go
// Connection pool tuning
db.SetMaxOpenConns(100)
db.SetMaxIdleConns(50)
db.SetConnMaxLifetime(5 * time.Minute)

// Compression for large payloads
func compress(data []byte) ([]byte, error) {
    var buf bytes.Buffer
    gz, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
    gz.Write(data)
    gz.Close()
    return buf.Bytes(), nil
}
```

---

## Estimated Timelines

| Tier | Tables | Rows | Extract | Validate | Load | Total |
|------|--------|------|---------|----------|------|-------|
| 1 | 10 | 2B | 20h | 30h | 15h | ~65h |
| 2 | 50 | 500M | 8h | 12h | 6h | ~26h |
| 3 | 440 | 50M | 2h | 3h | 1.5h | ~6.5h |
| **Total** | **500** | **2.5B** | | | | **~4 days** |

*With parallel execution across tiers, total migration: ~2-3 days*
