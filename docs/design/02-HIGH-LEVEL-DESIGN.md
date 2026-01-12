# High-Level Design - Data Migration (Quarantine and Correct)

## Data Flow Architecture

```
     LEGACY SYSTEM                    MIGRATION PIPELINE                    TARGET SYSTEM
    ╔═══════════════╗            ╔═════════════════════════╗            ╔═══════════════╗
    ║               ║            ║                         ║            ║               ║
    ║  ┌─────────┐  ║            ║    ┌───────────────┐    ║            ║  ┌─────────┐  ║
    ║  │Accounts │  ║───Extract──▶    │    STAGING    │    ║            ║  │Accounts │  ║
    ║  └─────────┘  ║            ║    │    DATABASE   │    ║───Load────▶║  └─────────┘  ║
    ║  ┌─────────┐  ║            ║    └───────┬───────┘    ║            ║  ┌─────────┐  ║
    ║  │ Trans.  │  ║            ║            │            ║            ║  │ Trans.  │  ║
    ║  └─────────┘  ║            ║            ▼            ║            ║  └─────────┘  ║
    ║  ┌─────────┐  ║            ║    ┌───────────────┐    ║            ║  ┌─────────┐  ║
    ║  │Customers│  ║            ║    │   VALIDATE    │    ║            ║  │Customers│  ║
    ║  └─────────┘  ║            ║    │   (Go Rules)  │    ║            ║  └─────────┘  ║
    ║               ║            ║    └───────┬───────┘    ║            ║               ║
    ╚═══════════════╝            ║            │            ║            ╚═══════════════╝
                                 ║    ┌───────┴───────┐    ║
                                 ║    │               │    ║
                                 ║  Valid          Invalid ║
                                 ║    │               │    ║
                                 ║    ▼               ▼    ║
                                 ║ ┌──────┐    ┌──────────┐║
                                 ║ │TRANS-│    │QUARANTINE│║
                                 ║ │FORM  │    │ DATABASE │║
                                 ║ └──┬───┘    └────┬─────┘║
                                 ║    │             │      ║
                                 ║    │      ┌──────┴────┐ ║
                                 ║    │      │ CORRECTION│ ║
                                 ║    │      │  PORTAL   │ ║
                                 ║    │      └──────┬────┘ ║
                                 ║    │◄────────────┘      ║
                                 ║    │  (Corrected)       ║
                                 ║    ▼                    ║
                                 ║ ┌──────┐                ║
                                 ║ │ LOAD │                ║
                                 ║ └──────┘                ║
                                 ╚═════════════════════════╝
```

---

## Pipeline Stages

| Stage | Description | Input | Output |
|-------|-------------|-------|--------|
| **Extract** | Pull data from legacy system in batches | Legacy tables | Staging tables populated |
| **Validate** | Apply schema, business, and referential rules | Staging records | Valid/Invalid classification |
| **Quarantine** | Store invalid records with error details | Invalid records | Quarantine records created |
| **Transform** | Map and convert valid data to target schema | Valid records | Transformed records |
| **Load** | Insert/update records in target system | Transformed records | Target tables populated |
| **Correct** | Manual/auto correction of quarantined data | Quarantine records | Corrected records re-queued |

---

## Airflow DAG Structure

```
data_migration_main_dag (Scheduled: Daily at 2:00 AM)
│
├── extract_task_group
│   ├── extract_accounts
│   ├── extract_customers
│   └── extract_transactions
│
├── validate_task_group (depends: extract_task_group)
│   ├── validate_accounts
│   ├── validate_customers
│   └── validate_transactions
│
├── quarantine_task_group (depends: validate_task_group)
│   ├── quarantine_invalid_records
│   └── send_quarantine_notifications
│
├── transform_task_group (depends: validate_task_group)
│   ├── transform_accounts
│   ├── transform_customers
│   └── transform_transactions
│
├── load_task_group (depends: transform_task_group)
│   ├── load_accounts
│   ├── load_customers
│   └── load_transactions
│
└── finalize_task_group (depends: load_task_group)
    ├── update_migration_status
    ├── generate_report
    └── cleanup_staging


quarantine_correction_dag (Triggered: On correction event)
│
├── fetch_corrected_records
├── revalidate_records
├── branch_on_validation
│   ├── [valid] transform_and_load
│   └── [invalid] update_quarantine_status
└── notify_completion
```

---

## Batch Processing Strategy

### Extraction Batching

```
┌─────────────────────────────────────────────────────────────────────┐
│                     BATCH EXTRACTION STRATEGY                        │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  Configuration:                                                      │
│  • Batch Size: 10,000 records (configurable per entity)              │
│  • Parallelism: 4 concurrent batches                                 │
│  • Checkpoint: After each batch completion                           │
│                                                                      │
│  Cursor Management:                                                  │
│  • Use monotonic ID or timestamp for ordering                        │
│  • Store last processed ID/timestamp in checkpoint table             │
│  • Resume from checkpoint on failure                                 │
│                                                                      │
│  Change Detection:                                                   │
│  • Compare ModifiedDate against last extraction timestamp            │
│  • Full extraction for initial load                                  │
│  • Incremental extraction for subsequent runs                        │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### Memory Management

```go
// Streaming pattern - process records without loading all into memory
func (e *Extractor) ExtractBatch(ctx context.Context, config ExtractConfig) error {
    rows, err := e.db.QueryContext(ctx, config.Query, config.LastID, config.BatchSize)
    if err != nil {
        return fmt.Errorf("query failed: %w", err)
    }
    defer rows.Close()

    batch := make([]Record, 0, config.BatchSize)
    for rows.Next() {
        var record Record
        if err := rows.Scan(&record); err != nil {
            return fmt.Errorf("scan failed: %w", err)
        }
        batch = append(batch, record)

        // Flush batch when full
        if len(batch) >= config.FlushSize {
            if err := e.staging.InsertBatch(ctx, batch); err != nil {
                return fmt.Errorf("insert batch failed: %w", err)
            }
            batch = batch[:0] // Reset slice, keep capacity
        }
    }

    // Flush remaining records
    if len(batch) > 0 {
        return e.staging.InsertBatch(ctx, batch)
    }
    return nil
}
```

---

## Error Handling Strategy

### Error Classification

| Error Type | Action | Retry | Example |
|------------|--------|-------|---------|
| **Transient** | Retry with backoff | Yes (3-5x) | DB timeout, network issue |
| **Validation** | Quarantine | No | Schema violation, business rule |
| **Critical** | Halt pipeline | No | Auth failure, config error |

### Retry Configuration

```yaml
retry:
  database_connection:
    max_attempts: 5
    backoff: exponential
    initial_delay: 1s
    max_delay: 30s
  
  network:
    max_attempts: 3
    backoff: exponential
    initial_delay: 2s
    max_delay: 16s
  
  deadlock:
    max_attempts: 3
    backoff: linear_with_jitter
    delay: 1s
    jitter: 500ms
```

---

## Quarantine Process Flow

```
┌─────────────┐
│   Record    │
│  Extracted  │
└──────┬──────┘
       │
       ▼
┌─────────────┐     ┌─────────────────────────────────────────────────┐
│  Validate   │     │           VALIDATION RULES                       │
│   Record    │────▶│  • Schema: required fields, types, formats       │
└──────┬──────┘     │  • Business: limits, ranges, status consistency  │
       │            │  • Referential: FK exists, lookup values valid   │
       │            └─────────────────────────────────────────────────┘
       │
   ┌───┴───┐
   │Valid? │
   └───┬───┘
       │
   Yes │           No
   ┌───┴───┐   ┌───┴───────────────────────────────────────┐
   │       │   │                                           │
   ▼       │   ▼                                           │
┌──────┐   │ ┌─────────────────────────────────────────┐   │
│Trans-│   │ │         QUARANTINE RECORD               │   │
│form  │   │ │                                         │   │
└──┬───┘   │ │  {                                      │   │
   │       │ │    "id": "QR-001",                      │   │
   ▼       │ │    "source_table": "accounts",          │   │
┌──────┐   │ │    "source_id": "ACC-12345",            │   │
│ Load │   │ │    "raw_data": {...},                   │   │
└──────┘   │ │    "validation_errors": [               │   │
           │ │      {                                  │   │
           │ │        "field": "balance",              │   │
           │ │        "rule": "non_negative",          │   │
           │ │        "message": "Balance cannot be    │   │
           │ │                    negative",           │   │
           │ │        "severity": "ERROR",             │   │
           │ │        "suggestion": "Set to 0 or       │   │
           │ │                      verify source"     │   │
           │ │      }                                  │   │
           │ │    ],                                   │   │
           │ │    "status": "PENDING",                 │   │
           │ │    "attempt_count": 1                   │   │
           │ │  }                                      │   │
           │ └─────────────────────────────────────────┘   │
           │                      │                        │
           │                      ▼                        │
           │            ┌─────────────────┐                │
           │            │   Correction    │                │
           │            │     Portal      │                │
           │            └────────┬────────┘                │
           │                     │                         │
           │                Corrected                      │
           │                     │                         │
           │                     ▼                         │
           │            ┌─────────────────┐                │
           │            │   Revalidate    │                │
           │            └────────┬────────┘                │
           │                     │                         │
           │              ┌──────┴──────┐                  │
           │              │             │                  │
           │           Valid        Invalid                │
           │              │             │                  │
           └──────────────┘             └──────────────────┘
                  │                            │
                  ▼                            ▼
           [Load to Target]           [Re-quarantine with
                                       incremented attempt]
```

---

## Monitoring & Metrics

### Key Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `migration_records_extracted_total` | Counter | Total records extracted by entity |
| `migration_records_validated_total` | Counter | Records validated (by result: valid/invalid) |
| `migration_records_quarantined_total` | Counter | Records quarantined (by reason) |
| `migration_records_loaded_total` | Counter | Records successfully loaded |
| `migration_quarantine_pending_count` | Gauge | Current pending quarantine records |
| `migration_batch_duration_seconds` | Histogram | Batch processing duration |
| `migration_validation_pass_rate` | Gauge | Percentage of records passing validation |

### Dashboard Panels

1. **Pipeline Health**: Overall status, active batches, error rate
2. **Throughput**: Records/second for each stage
3. **Quality**: Validation pass rate, quarantine rate trends
4. **Quarantine Queue**: Pending count, aging analysis, correction rate
5. **Performance**: Batch duration, database latency
