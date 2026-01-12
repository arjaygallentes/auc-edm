# ADR-006: Partition Task Strategy for Airflow DAGs

## Status

**Accepted**

## Context

For high-volume tables (300M+ rows), data extraction is partitioned by date or ID ranges for parallel processing. We need to decide how these partitions map to Airflow tasks:

1. **Single Task + Internal Parallelism**: One Airflow task that spawns multiple Go goroutines
2. **One Task Per Partition**: Each partition is a separate Airflow task (60+ tasks for 5 years of monthly data)
3. **Chunked Partitions**: Group partitions into chunks, each chunk is one Airflow task

### Constraints

- 500+ tables to migrate
- Some tables have 300M+ rows with 60+ monthly partitions
- Need visibility into extraction progress
- Need granular retry capability for failed partitions
- Must not overwhelm Airflow scheduler

## Decision

We will use a **Tiered Hybrid Approach** based on table volume:

| Tier | Volume | Strategy | Tasks per Table |
|------|--------|----------|-----------------|
| Tier 1 | >100M rows | Chunked Partitions (6 months/chunk) | 10-12 tasks |
| Tier 2 | 1M-100M rows | Single Task + Internal Parallelism | 1 task |
| Tier 3 | <1M rows | Single Task (Full Load) | 1 task |

### Tier 1: Chunked Partition Tasks

```
60 monthly partitions → 10 chunks (6 months each) → 10 Airflow tasks

┌────────────────────────────────────────────────────────────┐
│  chunk_00: Jan-Jun 2020  (6 partitions, ~30M rows)        │
│  chunk_01: Jul-Dec 2020  (6 partitions, ~30M rows)        │
│  chunk_02: Jan-Jun 2021  (6 partitions, ~35M rows)        │
│  ...                                                       │
│  chunk_09: Jul-Dec 2024  (6 partitions, ~40M rows)        │
└────────────────────────────────────────────────────────────┘
```

Each chunk task:
- Extracts 6 months of data
- Uses internal Go parallelism for the 6 partitions
- Can be retried independently if it fails
- Shows progress in Airflow UI

### Tier 2 & 3: Single Task with Internal Parallelism

```
┌────────────────────────────────────────────────────────────┐
│  extract_accounts (1 task)                                 │
│  └─ Internal: 4 goroutines with cursor-based batching     │
│  └─ Checkpointing for resumability                        │
└────────────────────────────────────────────────────────────┘
```

## Consequences

### Positive

- **Manageable task count**: ~250 extraction tasks total instead of 3,000+
- **Granular retry for Tier 1**: Failed chunks can be retried without re-extracting successful chunks
- **Progress visibility**: Airflow UI shows chunk completion status
- **Resource control**: Airflow pools limit concurrent extractions across all tables
- **Efficient parallelism**: Go goroutines handle fine-grained parallelism within tasks

### Negative

- **Mixed strategies**: Different tiers use different approaches (complexity)
- **Chunk boundaries**: Failure at chunk boundary requires chunk retry

### Mitigations

| Risk | Mitigation |
|------|------------|
| Mixed strategy complexity | Clear tier classification rules; automated DAG generation |
| Chunk boundary failures | Checkpointing within chunks; reasonable chunk size |

## Task Count Analysis

```
Tier 1 (~10 tables):    10 tables × 10 chunks = 100 tasks
Tier 2 (~50 tables):    50 tables × 1 task   =  50 tasks
Tier 3 (~440 tables):   100 grouped tasks    = 100 tasks
─────────────────────────────────────────────────────────────
TOTAL EXTRACTION TASKS:                       ~250 tasks
```

## Alternatives Considered

### 1. One Task Per Partition (All Tiers)

```
10 Tier 1 tables × 60 partitions = 600 tasks
50 Tier 2 tables × 20 partitions = 1,000 tasks
440 Tier 3 tables × 1 partition  = 440 tasks
─────────────────────────────────────────────
TOTAL: 2,040 tasks (too many)
```

**Rejected**: Overwhelming Airflow scheduler; excessive task overhead.

### 2. Single Task for All Tiers

**Rejected**: No visibility into Tier 1 progress; all-or-nothing retry for 300M row tables.

### 3. Dynamic Task Mapping (Airflow 2.3+)

**Considered**: Could use `expand()` for dynamic task generation, but adds complexity and requires Airflow 2.3+.

## References

- [Airflow Task Groups](https://airflow.apache.org/docs/apache-airflow/stable/concepts/task-groups.html)
- [Airflow Pools](https://airflow.apache.org/docs/apache-airflow/stable/concepts/pools.html)
