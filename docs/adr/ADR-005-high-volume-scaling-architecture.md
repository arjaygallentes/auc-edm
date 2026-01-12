# ADR-005: High-Volume Scaling Architecture

## Status

**Accepted**

## Context

The data migration system must handle:
- **Hundreds of tables** (500+ entities)
- **High-volume tables** with 300M+ records
- **Varying table sizes** requiring different processing strategies
- **Limited maintenance windows** for production cutover

The initial single quarantine table design needs to scale for this volume while maintaining:
- Processing efficiency
- Memory constraints
- Acceptable migration timelines
- Operational manageability

## Decision

We will implement a **Tiered Processing Architecture** with **Partitioned Quarantine Storage**.

### Tier Classification

| Tier | Row Count | Strategy | Parallelism |
|------|-----------|----------|-------------|
| Tier 1 | >100M | Partition-parallel extraction | 8-12 workers |
| Tier 2 | 1M-100M | Cursor-based batching | 4 workers |
| Tier 3 | <1M | Full table load | 1-2 workers |

### Partitioned Quarantine Table

```sql
-- Partition by EntityType for query isolation
CREATE PARTITION FUNCTION pf_QuarantineByEntity (VARCHAR(100))
AS RANGE LEFT FOR VALUES ('accounts', 'customers', 'transactions', ...);

CREATE TABLE quarantine.Records (
    QuarantineID UNIQUEIDENTIFIER DEFAULT NEWID(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    EntityType VARCHAR(100) NOT NULL,
    SourceID VARCHAR(100) NOT NULL,
    RawData VARBINARY(MAX) NOT NULL,      -- Compressed JSON
    CorrectedData VARBINARY(MAX),
    ErrorCodes VARCHAR(500),
    Status TINYINT NOT NULL,
    CreatedAt DATETIME2,
    CONSTRAINT PK_Quarantine PRIMARY KEY (EntityType, QuarantineID)
) ON ps_QuarantineByEntity(EntityType);
```

### Processing Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    ENTITY REGISTRY                           │
│              (500+ tables with metadata)                     │
└─────────────────────────────────────────────────────────────┘
                            │
        ┌───────────────────┼───────────────────┐
        ▼                   ▼                   ▼
   ┌─────────┐        ┌─────────┐        ┌─────────┐
   │ TIER 1  │        │ TIER 2  │        │ TIER 3  │
   │ >100M   │        │ 1M-100M │        │  <1M    │
   │         │        │         │        │         │
   │Parallel │        │ Batched │        │  Bulk   │
   │Partition│        │ Cursor  │        │  Load   │
   └─────────┘        └─────────┘        └─────────┘
        │                   │                   │
        └───────────────────┼───────────────────┘
                            ▼
              ┌─────────────────────────────┐
              │  PARTITIONED QUARANTINE     │
              │  (By EntityType)            │
              └─────────────────────────────┘
```

## Consequences

### Positive

- **Scalable**: Handles 300M+ row tables efficiently
- **Isolated**: Entity partitions prevent cross-entity contention
- **Flexible**: Different strategies per table size
- **Memory efficient**: Streaming processing, compressed storage
- **Maintainable**: Dynamic DAG generation reduces code duplication

### Negative

- **Complexity**: More moving parts than simple design
- **Configuration**: Each entity requires tier classification
- **Monitoring**: More DAGs and partitions to track

### Mitigations

| Risk | Mitigation |
|------|------------|
| Configuration overhead | YAML-based entity registry with defaults |
| Monitoring complexity | Unified dashboard aggregating all tiers |
| Partition management | Automated partition maintenance jobs |

## Key Design Decisions

### 1. Compressed Storage
JSON payloads compressed with gzip (~70% reduction) to handle large record volumes.

### 2. Streaming Validation
Records processed via cursor-based streaming to avoid memory exhaustion.

### 3. Partition-Aligned Indexes
All indexes aligned with EntityType partition for query efficiency.

### 4. Dynamic DAG Generation
Airflow DAGs auto-generated from entity configuration YAML.

### 5. Tiered Scheduling
- Tier 3 (reference data) → runs first
- Tier 2 (core entities) → runs after reference
- Tier 1 (high volume) → runs last with dependencies resolved

## Performance Estimates

| Entity | Rows | Est. Extract | Est. Validate | Est. Load |
|--------|------|--------------|---------------|-----------|
| 300M table | 300M | ~4 hours | ~6 hours | ~3 hours |
| 50M table | 50M | ~45 min | ~1.5 hours | ~30 min |
| 10M table | 10M | ~15 min | ~25 min | ~10 min |
| 100K table | 100K | ~1 min | ~2 min | ~1 min |

## References

- [SQL Server Table Partitioning](https://docs.microsoft.com/en-us/sql/relational-databases/partitions/partitioned-tables-and-indexes)
- [Airflow Dynamic DAG Generation](https://airflow.apache.org/docs/apache-airflow/stable/howto/dynamic-dag-generation.html)
