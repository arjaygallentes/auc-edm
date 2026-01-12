# Extraction Logic - From Legacy to Staging

## Overview

This document details how data is extracted from legacy tables into staging tables, including the JSON serialization process, compression, and parallelization strategies.

---

## Extraction Flow

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         EXTRACTION PROCESS OVERVIEW                              │
└─────────────────────────────────────────────────────────────────────────────────┘

   LEGACY DATABASE                                              STAGING DATABASE
  ┌─────────────────────────────────────────┐                 ┌─────────────────┐
  │                                         │                 │                 │
  │  ┌─────────────────────────────────┐   │                 │  ┌───────────┐  │
  │  │        dbo.Transactions         │   │                 │  │  staging. │  │
  │  │  ┌─────┬─────┬─────┬─────────┐  │   │   EXTRACT       │  │Transactions│  │
  │  │  │ ID  │Date │Amt  │AcctID   │  │   │                 │  │           │  │
  │  │  ├─────┼─────┼─────┼─────────┤  │   │  ┌─────────┐    │  │┌─────────┐│  │
  │  │  │TXN1 │01/01│100  │ACC001   │──┼───┼─▶│ Extract │───▶│  ││ BatchID ││  │
  │  │  │TXN2 │01/02│200  │ACC002   │  │   │  │ Worker  │    │  ││SourceID││  │
  │  │  │TXN3 │01/03│150  │ACC001   │  │   │  └─────────┘    │  ││ RawData ││  │
  │  │  │ ... │ ... │ ... │ ...     │  │   │                 │  ││ (JSON)  ││  │
  │  │  │TXNn │12/31│500  │ACC999   │  │   │                 │  │└─────────┘│  │
  │  │  └─────┴─────┴─────┴─────────┘  │   │                 │  └───────────┘  │
  │  │         300 Million Rows        │   │                 │                 │
  │  └─────────────────────────────────┘   │                 │                 │
  └─────────────────────────────────────────┘                 └─────────────────┘
```

---

## Why JSON in Staging?

| Reason | Explanation |
|--------|-------------|
| **Schema Flexibility** | Legacy tables may have varying schemas; JSON handles any structure |
| **Decoupling** | Staging schema doesn't need to match source or target |
| **Validation Independence** | Can validate against rules without schema constraints |
| **Correction Support** | Easy to modify individual fields during correction |
| **Audit Trail** | Original data preserved exactly as extracted |

---

## Extraction Strategies by Tier

### Strategy Selection Flow

```
                         ┌─────────────────┐
                         │  Table Size?    │
                         └────────┬────────┘
                                  │
            ┌─────────────────────┼─────────────────────┐
            │                     │                     │
            ▼                     ▼                     ▼
     ┌─────────────┐       ┌─────────────┐       ┌─────────────┐
     │   > 100M    │       │  1M - 100M  │       │    < 1M     │
     │   rows      │       │    rows     │       │    rows     │
     └──────┬──────┘       └──────┬──────┘       └──────┬──────┘
            │                     │                     │
            ▼                     ▼                     ▼
     ┌─────────────┐       ┌─────────────┐       ┌─────────────┐
     │  CHUNKED    │       │   CURSOR    │       │    FULL     │
     │  PARTITION  │       │   BATCH     │       │    LOAD     │
     │             │       │             │       │             │
     │ • 10 chunks │       │ • 1 task    │       │ • 1 task    │
     │ • 6mo each  │       │ • 4 workers │       │ • In-memory │
     │ • Airflow   │       │ • Checkpoint│       │ • Fast      │
     │   tasks     │       │             │       │             │
     └─────────────┘       └─────────────┘       └─────────────┘
```

---

## Strategy 1: Chunked Partition (Tier 1)

### Concept

For tables >100M rows, partitions are grouped into chunks. Each chunk is an Airflow task.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│              CHUNKED PARTITION EXTRACTION (Tier 1)                               │
│              Example: transactions (300M rows, 5 years)                          │
└─────────────────────────────────────────────────────────────────────────────────┘

   60 Monthly Partitions → 10 Chunks (6 months each)

   ┌─────────────────────────────────────────────────────────────────────────────┐
   │  CHUNK 0                    CHUNK 1                    CHUNK 2              │
   │  ┌─────────────────────┐   ┌─────────────────────┐   ┌─────────────────┐   │
   │  │ Jan 2020 (~5M)      │   │ Jul 2020 (~5M)      │   │ Jan 2021 (~6M)  │   │
   │  │ Feb 2020 (~5M)      │   │ Aug 2020 (~5M)      │   │ Feb 2021 (~6M)  │   │
   │  │ Mar 2020 (~5M)      │   │ Sep 2020 (~5M)      │   │ Mar 2021 (~6M)  │   │
   │  │ Apr 2020 (~5M)      │   │ Oct 2020 (~5M)      │   │ Apr 2021 (~6M)  │   │
   │  │ May 2020 (~5M)      │   │ Nov 2020 (~5M)      │   │ May 2021 (~6M)  │   │
   │  │ Jun 2020 (~5M)      │   │ Dec 2020 (~5M)      │   │ Jun 2021 (~6M)  │   │
   │  └─────────┬───────────┘   └─────────┬───────────┘   └────────┬────────┘   │
   │            │                         │                        │            │
   │            ▼                         ▼                        ▼            │
   │     Airflow Task 0            Airflow Task 1           Airflow Task 2      │
   │     (6 goroutines)            (6 goroutines)           (6 goroutines)      │
   │                                                                             │
   └─────────────────────────────────────────────────────────────────────────────┘
```

### Go Implementation

```go
// internal/migration/chunk_extractor.go

package migration

import (
    "context"
    "time"

    "github.com/google/uuid"
    "golang.org/x/sync/errgroup"
)

type ChunkExtractor struct {
    sourceDB    *sql.DB
    stagingRepo StagingRepository
    entity      EntityConfig
    metrics     *ExtractMetrics
}

type Chunk struct {
    Index     int
    StartDate time.Time
    EndDate   time.Time
}

// ExtractChunk extracts a single chunk (called by Airflow task)
func (e *ChunkExtractor) ExtractChunk(ctx context.Context, batchID uuid.UUID, startDate, endDate time.Time) (*ChunkResult, error) {
    result := &ChunkResult{
        StartDate: startDate,
        EndDate:   endDate,
        StartTime: time.Now(),
    }
    
    // Generate monthly partitions within this chunk
    partitions := e.generatePartitionsForChunk(startDate, endDate)
    
    // Process partitions in parallel within chunk
    g, ctx := errgroup.WithContext(ctx)
    g.SetLimit(len(partitions)) // Parallel within chunk (e.g., 6)
    
    for _, p := range partitions {
        partition := p
        g.Go(func() error {
            count, err := e.extractPartition(ctx, batchID, partition)
            if err != nil {
                return err
            }
            result.RecordCount += count
            return nil
        })
    }
    
    if err := g.Wait(); err != nil {
        return nil, err
    }
    
    result.EndTime = time.Now()
    result.Duration = result.EndTime.Sub(result.StartTime)
    
    return result, nil
}

func (e *ChunkExtractor) generatePartitionsForChunk(start, end time.Time) []Partition {
    var partitions []Partition
    
    current := start
    for current.Before(end) {
        next := current.AddDate(0, 1, 0)
        if next.After(end) {
            next = end
        }
        
        partitions = append(partitions, Partition{
            Column:    e.entity.Config.Extract.PartitionColumn,
            StartDate: current,
            EndDate:   next,
        })
        
        current = next
    }
    
    return partitions
}

func (e *ChunkExtractor) extractPartition(ctx context.Context, batchID uuid.UUID, p Partition) (int64, error) {
    query := e.buildExtractionQuery(p)
    
    rows, err := e.sourceDB.QueryContext(ctx, query,
        sql.Named("start", p.StartDate),
        sql.Named("end", p.EndDate),
    )
    if err != nil {
        return 0, err
    }
    defer rows.Close()
    
    var count int64
    batch := make([]StagingRecord, 0, e.entity.Config.Extract.BatchSize)
    
    for rows.Next() {
        var sourceID string
        var rawJSON []byte
        
        if err := rows.Scan(&sourceID, &rawJSON); err != nil {
            return 0, err
        }
        
        compressed, _ := compress(rawJSON)
        
        batch = append(batch, StagingRecord{
            BatchID:  batchID,
            SourceID: sourceID,
            RawData:  compressed,
            Status:   StatusPending,
        })
        
        count++
        
        if len(batch) >= e.entity.Config.Extract.BatchSize {
            if err := e.stagingRepo.BulkInsert(ctx, e.entity.Name, batch); err != nil {
                return 0, err
            }
            batch = batch[:0]
        }
    }
    
    if len(batch) > 0 {
        if err := e.stagingRepo.BulkInsert(ctx, e.entity.Name, batch); err != nil {
            return 0, err
        }
    }
    
    return count, nil
}

func (e *ChunkExtractor) buildExtractionQuery(p Partition) string {
    return fmt.Sprintf(`
        SELECT 
            CAST(%s AS VARCHAR(100)) AS SourceID,
            (SELECT * FROM %s.%s t2 WHERE t2.%s = t1.%s FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) AS RawData
        FROM %s.%s t1
        WHERE %s >= @start AND %s < @end
        ORDER BY %s
    `,
        e.entity.PrimaryKey,
        e.entity.Source.Schema, e.entity.Source.Table,
        e.entity.PrimaryKey, e.entity.PrimaryKey,
        e.entity.Source.Schema, e.entity.Source.Table,
        p.Column, p.Column,
        e.entity.PrimaryKey,
    )
}
```

### CLI Interface

```go
// cmd/migrator/extract.go

func extractCmd() *cobra.Command {
    cmd := &cobra.Command{
        Use:   "extract",
        Short: "Extract data from legacy system",
    }
    
    var entity string
    var startDate, endDate string
    var batchSize, parallelism int
    
    cmd.Flags().StringVar(&entity, "entity", "", "Entity name")
    cmd.Flags().StringVar(&startDate, "start-date", "", "Chunk start date (YYYY-MM-DD)")
    cmd.Flags().StringVar(&endDate, "end-date", "", "Chunk end date (YYYY-MM-DD)")
    cmd.Flags().IntVar(&batchSize, "batch-size", 10000, "Batch size")
    cmd.Flags().IntVar(&parallelism, "parallelism", 4, "Parallelism within chunk")
    
    cmd.RunE = func(cmd *cobra.Command, args []string) error {
        // Parse dates
        start, _ := time.Parse("2006-01-02", startDate)
        end, _ := time.Parse("2006-01-02", endDate)
        
        // Create extractor
        extractor := NewChunkExtractor(db, stagingRepo, entityConfig)
        
        // Extract chunk
        result, err := extractor.ExtractChunk(ctx, batchID, start, end)
        if err != nil {
            return err
        }
        
        fmt.Printf("Extracted %d records in %v\n", result.RecordCount, result.Duration)
        return nil
    }
    
    return cmd
}
```

### Airflow Task Invocation

```bash
# Chunk 0: Jan-Jun 2020
/opt/migrator/bin/migrator extract \
    --entity=transactions \
    --start-date="2020-01-01" \
    --end-date="2020-07-01" \
    --batch-size=50000 \
    --parallelism=6
```

---

## Strategy 2: Cursor Batch (Tier 2)

### Concept

For tables 1M-100M rows, use cursor-based batching with checkpointing.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                     CURSOR BATCH EXTRACTION (Tier 2)                             │
│                     Example: accounts (15M rows)                                 │
└─────────────────────────────────────────────────────────────────────────────────┘

   Single Airflow Task with Internal Checkpointing

   ┌─────────────────────────────────────────────────────────────────────────────┐
   │                                                                              │
   │    ACC-00000001 ─┐                                                           │
   │    ACC-00000002  │ Batch 1                                                   │
   │    ...           │ (10,000 records)                                          │
   │    ACC-00010000 ─┘                                                           │
   │                   ◄─── Checkpoint: ACC-00010000                              │
   │                                                                              │
   │    ACC-00010001 ─┐                                                           │
   │    ACC-00010002  │ Batch 2                                                   │
   │    ...           │ (10,000 records)                                          │
   │    ACC-00020000 ─┘                                                           │
   │                   ◄─── Checkpoint: ACC-00020000                              │
   │                                                                              │
   │    ... (1,500 batches total)                                                 │
   │                                                                              │
   │    If task fails at batch 750, restart resumes from checkpoint               │
   │                                                                              │
   └─────────────────────────────────────────────────────────────────────────────┘
```

### Go Implementation

```go
// internal/migration/cursor_extractor.go

type CursorExtractor struct {
    sourceDB    *sql.DB
    stagingRepo StagingRepository
    checkpoints CheckpointRepository
    entity      EntityConfig
}

func (e *CursorExtractor) Extract(ctx context.Context, batchID uuid.UUID) (*ExtractResult, error) {
    result := &ExtractResult{BatchID: batchID, StartTime: time.Now()}
    
    // Get checkpoint for resumability
    checkpoint, _ := e.checkpoints.Get(ctx, e.entity.Name)
    lastID := ""
    if checkpoint != nil {
        lastID = checkpoint.LastProcessedID
        result.ResumedFrom = lastID
    }
    
    batchSize := e.entity.Config.Extract.BatchSize
    
    for {
        // Extract batch using keyset pagination
        records, newLastID, err := e.extractBatch(ctx, batchID, lastID, batchSize)
        if err != nil {
            return nil, err
        }
        
        if len(records) == 0 {
            break
        }
        
        // Insert to staging
        if err := e.stagingRepo.BulkInsert(ctx, e.entity.Name, records); err != nil {
            return nil, err
        }
        
        // Save checkpoint after each batch
        e.checkpoints.Save(ctx, &Checkpoint{
            EntityType:      e.entity.Name,
            LastProcessedID: newLastID,
            LastBatchID:     batchID,
        })
        
        result.TotalRecords += int64(len(records))
        lastID = newLastID
        
        if len(records) < batchSize {
            break // Last batch
        }
    }
    
    result.EndTime = time.Now()
    return result, nil
}

func (e *CursorExtractor) extractBatch(ctx context.Context, batchID uuid.UUID, afterID string, limit int) ([]StagingRecord, string, error) {
    // Keyset pagination query (faster than OFFSET)
    query := fmt.Sprintf(`
        SELECT TOP (@limit)
            CAST(%s AS VARCHAR(100)) AS SourceID,
            (SELECT * FROM %s.%s t2 WHERE t2.%s = t1.%s FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) AS RawData
        FROM %s.%s t1
        WHERE %s > @afterID
        ORDER BY %s
    `,
        e.entity.PrimaryKey,
        e.entity.Source.Schema, e.entity.Source.Table,
        e.entity.PrimaryKey, e.entity.PrimaryKey,
        e.entity.Source.Schema, e.entity.Source.Table,
        e.entity.PrimaryKey,
        e.entity.PrimaryKey,
    )
    
    rows, err := e.sourceDB.QueryContext(ctx, query,
        sql.Named("limit", limit),
        sql.Named("afterID", afterID),
    )
    if err != nil {
        return nil, "", err
    }
    defer rows.Close()
    
    var records []StagingRecord
    var lastID string
    
    for rows.Next() {
        var sourceID string
        var rawJSON []byte
        rows.Scan(&sourceID, &rawJSON)
        
        compressed, _ := compress(rawJSON)
        records = append(records, StagingRecord{
            BatchID:  batchID,
            SourceID: sourceID,
            RawData:  compressed,
        })
        lastID = sourceID
    }
    
    return records, lastID, nil
}
```

---

## Strategy 3: Full Load (Tier 3)

### Concept

For tables <1M rows, load entire table in one operation.

```go
// internal/migration/full_extractor.go

type FullLoadExtractor struct {
    sourceDB    *sql.DB
    stagingRepo StagingRepository
    entity      EntityConfig
}

func (e *FullLoadExtractor) Extract(ctx context.Context, batchID uuid.UUID) (*ExtractResult, error) {
    query := fmt.Sprintf(`
        SELECT 
            CAST(%s AS VARCHAR(100)) AS SourceID,
            (SELECT * FROM %s.%s t2 WHERE t2.%s = t1.%s FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) AS RawData
        FROM %s.%s t1
        ORDER BY %s
    `,
        e.entity.PrimaryKey,
        e.entity.Source.Schema, e.entity.Source.Table,
        e.entity.PrimaryKey, e.entity.PrimaryKey,
        e.entity.Source.Schema, e.entity.Source.Table,
        e.entity.PrimaryKey,
    )
    
    rows, err := e.sourceDB.QueryContext(ctx, query)
    if err != nil {
        return nil, err
    }
    defer rows.Close()
    
    var records []StagingRecord
    for rows.Next() {
        var sourceID string
        var rawJSON []byte
        rows.Scan(&sourceID, &rawJSON)
        
        compressed, _ := compress(rawJSON)
        records = append(records, StagingRecord{
            BatchID:  batchID,
            SourceID: sourceID,
            RawData:  compressed,
        })
    }
    
    // Single bulk insert
    if err := e.stagingRepo.BulkInsert(ctx, e.entity.Name, records); err != nil {
        return nil, err
    }
    
    return &ExtractResult{TotalRecords: int64(len(records))}, nil
}
```

---

## Staging Table Schema

```sql
-- Per-entity staging table
CREATE TABLE staging.Transactions (
    StagingID BIGINT IDENTITY(1,1) PRIMARY KEY,
    BatchID UNIQUEIDENTIFIER NOT NULL,
    SourceID VARCHAR(100) NOT NULL,
    RawData VARBINARY(MAX) NOT NULL,        -- Compressed JSON
    ProcessingStatus TINYINT DEFAULT 0,      -- 0=Pending, 1=Valid, 2=Invalid
    ChunkIndex INT,                          -- For Tier 1 tracking
    ExtractedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    
    INDEX IX_Staging_BatchStatus (BatchID, ProcessingStatus),
    INDEX IX_Staging_SourceID (SourceID)
) WITH (DATA_COMPRESSION = PAGE);

-- Checkpoint table for resumability
CREATE TABLE staging.ExtractionCheckpoint (
    EntityType VARCHAR(100) PRIMARY KEY,
    LastProcessedID VARCHAR(100) NOT NULL,
    LastBatchID UNIQUEIDENTIFIER NOT NULL,
    RecordsProcessed BIGINT DEFAULT 0,
    UpdatedAt DATETIME2 DEFAULT SYSUTCDATETIME()
);
```

---

## JSON Serialization (SQL Server)

```sql
-- FOR JSON PATH converts row to JSON object
SELECT 
    transaction_id AS SourceID,
    (
        SELECT t2.*
        FROM dbo.Transactions t2 
        WHERE t2.transaction_id = t1.transaction_id 
        FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
    ) AS RawData
FROM dbo.Transactions t1
WHERE transaction_date >= '2024-01-01' AND transaction_date < '2024-02-01';

-- Example output:
-- SourceID: "TXN-000000001"
-- RawData: {
--     "transaction_id": "TXN-000000001",
--     "transaction_date": "2024-01-15T10:30:00",
--     "amount": 150.00,
--     "account_id": "ACC-00001234",
--     "status": "COMPLETED",
--     "description": "Transfer to savings"
-- }
```

---

## Compression

```go
// ~70% size reduction with gzip
import (
    "bytes"
    "compress/gzip"
)

func compress(data []byte) ([]byte, error) {
    var buf bytes.Buffer
    gz, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
    gz.Write(data)
    gz.Close()
    return buf.Bytes(), nil
}

// Example:
// Original JSON: 500 bytes
// Compressed:    150 bytes
//
// 300M records × 500 bytes = 150GB (uncompressed)
// 300M records × 150 bytes = 45GB (compressed)
```

---

## Complete Extraction Flow

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                        COMPLETE EXTRACTION FLOW                                  │
└─────────────────────────────────────────────────────────────────────────────────┘

   1. AIRFLOW TRIGGERS TASK
   ────────────────────────
   
   Tier 1 (Chunked):
   ┌────────────────────────────────────────────────────────────────┐
   │  migrator extract --entity=transactions \                      │
   │                   --start-date="2024-01-01" \                  │
   │                   --end-date="2024-07-01"                      │
   └────────────────────────────────────────────────────────────────┘
   
   Tier 2/3 (Full):
   ┌────────────────────────────────────────────────────────────────┐
   │  migrator extract --entity=accounts                            │
   └────────────────────────────────────────────────────────────────┘

   2. GO APPLICATION PROCESSES
   ───────────────────────────
   
   ┌────────────────────────────────────────────────────────────────┐
   │  a. Load entity configuration                                  │
   │  b. Create/get batch ID                                        │
   │  c. For Tier 1: Generate partitions within chunk               │
   │  d. For Tier 2: Get checkpoint for resume                      │
   │  e. Execute SQL with FOR JSON                                  │
   │  f. Compress JSON payload                                      │
   │  g. Bulk insert to staging                                     │
   │  h. Update checkpoint/metrics                                  │
   │  i. Repeat until complete                                      │
   └────────────────────────────────────────────────────────────────┘

   3. STAGING TABLE POPULATED
   ──────────────────────────
   
   ┌────────────────────────────────────────────────────────────────┐
   │  staging.Transactions                                          │
   │  ┌──────────┬──────────────┬─────────────┬──────────────────┐ │
   │  │StagingID │SourceID      │ RawData     │ ProcessingStatus │ │
   │  ├──────────┼──────────────┼─────────────┼──────────────────┤ │
   │  │ 1        │ TXN-00000001 │ 0x1F8B08... │ 0 (PENDING)      │ │
   │  │ 2        │ TXN-00000002 │ 0x1F8B08... │ 0 (PENDING)      │ │
   │  │ ...      │ ...          │ ...         │ ...              │ │
   │  └──────────┴──────────────┴─────────────┴──────────────────┘ │
   └────────────────────────────────────────────────────────────────┘

   4. READY FOR VALIDATION
   ───────────────────────
   
   Next step: Validator reads from staging, validates, routes to
   transform (valid) or quarantine (invalid)
```
