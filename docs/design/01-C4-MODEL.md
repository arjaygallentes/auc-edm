# C4 Model - Data Migration System (Quarantine and Correct)

## Technology Stack

| Component | Technology |
|-----------|------------|
| Migration Logic | Go (Golang) 1.21+ |
| Orchestration | Apache Airflow 2.x |
| Database | SQL Server 2019+ |
| Monitoring | Prometheus + Grafana |

---

## Level 1: System Context Diagram

```
                    ┌───────────────────┐
                    │   Data Steward    │
                    │     [Person]      │
                    │                   │
                    │ Reviews and       │
                    │ corrects          │
                    │ quarantined data  │
                    └─────────┬─────────┘
                              │
                              │ Reviews/Corrects
                              ▼
┌───────────────┐    ┌───────────────────────────┐    ┌───────────────┐
│    Legacy     │    │   Data Migration System   │    │    Target     │
│    System     │───▶│       [Software]          │───▶│    System     │
│  [External]   │    │                           │    │  [External]   │
│               │    │ Extracts, validates,      │    │               │
│ Source of     │    │ transforms, and loads     │    │ New system    │
│ truth for     │    │ legacy data using         │    │ receiving     │
│ historical    │    │ quarantine approach       │    │ migrated      │
│ data          │    │                           │    │ data          │
└───────────────┘    └───────────────────────────┘    └───────────────┘
                              │
                              │ Sends alerts
                              ▼
                    ┌───────────────────┐
                    │  Operations Team  │
                    │     [Person]      │
                    │                   │
                    │ Monitors pipeline │
                    │ health and        │
                    │ performance       │
                    └───────────────────┘
```

### Context Description

| Element | Type | Description |
|---------|------|-------------|
| Legacy System | External System | Source database (SQL Server) containing historical data |
| Data Migration System | Software System | Extracts, validates, transforms, loads data using quarantine pattern |
| Target System | External System | New system receiving clean, validated migrated data |
| Data Steward | Person | Reviews quarantined records and applies corrections |
| Operations Team | Person | Monitors pipeline health and handles escalations |

---

## Level 2: Container Diagram

```
┌─────────────────┐                                          ┌─────────────────┐
│  Legacy System  │                                          │  Target System  │
│   (SQL Server)  │                                          │   (SQL Server)  │
└────────┬────────┘                                          └────────▲────────┘
         │                                                            │
         │ Extract                                              Load  │
         ▼                                                            │
┌─────────────────────────────────────────────────────────────────────┴─────────┐
│                         Data Migration System                                  │
│                                                                                │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                        Apache Airflow [Orchestrator]                     │  │
│  │  • Schedules and triggers migration pipelines                            │  │
│  │  • Manages dependencies between tasks                                    │  │
│  │  • Handles retries and failure notifications                             │  │
│  │                                                                          │  │
│  │  DAGs: migration_main_dag | quarantine_process_dag | correction_dag      │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
│                                    │                                           │
│                                    │ Triggers                                  │
│                                    ▼                                           │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                     Go Migration Services [Application]                  │  │
│  │                                                                          │  │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────────┐ │  │
│  │  │  Extractor  │  │  Validator  │  │ Transformer │  │     Loader      │ │  │
│  │  │   Service   │  │   Service   │  │   Service   │  │     Service     │ │  │
│  │  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────────┘ │  │
│  │                                                                          │  │
│  │  ┌───────────────────────────────────────────────────────────────────┐  │  │
│  │  │                    Quarantine Service                              │  │  │
│  │  │  • Stores invalid records with validation errors                   │  │  │
│  │  │  • Tracks correction status and attempts                           │  │  │
│  │  │  • Reprocesses corrected records                                   │  │  │
│  │  └───────────────────────────────────────────────────────────────────┘  │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
│                                    │                                           │
│  ┌─────────────────────────────────▼───────────────────────────────────────┐  │
│  │                         SQL Server Databases                             │  │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌─────────────┐  │  │
│  │  │   Staging    │  │  Quarantine  │  │    Audit     │  │   Config    │  │  │
│  │  │   Database   │  │   Database   │  │   Database   │  │  Database   │  │  │
│  │  └──────────────┘  └──────────────┘  └──────────────┘  └─────────────┘  │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
│                                                                                │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                    Correction Portal [Web Application]                   │  │
│  │  • View quarantined records    • Apply manual corrections                │  │
│  │  • Bulk correction operations  • Resubmit for revalidation               │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────────────────┘
```

### Container Descriptions

| Container | Technology | Description |
|-----------|------------|-------------|
| Apache Airflow | Python/Airflow 2.x | Orchestration layer managing DAG execution and scheduling |
| Go Migration Services | Go 1.21+ | Core business logic for ETL and quarantine |
| Staging Database | SQL Server | Temporary storage for extracted legacy data |
| Quarantine Database | SQL Server | Stores invalid records with validation errors |
| Audit Database | SQL Server | Complete migration history and lineage tracking |
| Config Database | SQL Server | Validation rules and transformation mappings |
| Correction Portal | Go + HTML/JS | Web interface for data stewards |

---

## Level 3: Component Diagram - Go Migration Services

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              cmd/migrator [CLI]                                  │
│  • migrator extract --entity=accounts --batch-size=1000                         │
│  • migrator validate --batch-id=xxx                                             │
│  • migrator transform --batch-id=xxx                                            │
│  • migrator load --batch-id=xxx                                                 │
│  • migrator quarantine reprocess --quarantine-id=xxx                            │
└─────────────────────────────────────────────────────────────────────────────────┘
                                     │ Uses
                                     ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                          internal/migration                                      │
│                                                                                  │
│  ┌─────────────────────────────────────────────────────────────────────────┐    │
│  │                         Orchestrator                                     │    │
│  │  • Coordinates the full migration pipeline                               │    │
│  │  • Manages batch creation and tracking                                   │    │
│  │  • Implements circuit breaker for external calls                         │    │
│  └────────────────────────────────────┬────────────────────────────────────┘    │
│           ┌───────────────────────────┼───────────────────────────┐              │
│           ▼                           ▼                           ▼              │
│  ┌─────────────────┐        ┌─────────────────┐        ┌─────────────────┐      │
│  │    Extractor    │        │    Validator    │        │   Transformer   │      │
│  │ • Batch reading │        │ • Schema rules  │        │ • Field mapping │      │
│  │ • Change detect │        │ • Business rules│        │ • Type convert  │      │
│  │ • Checkpoint    │        │ • Ref. integrity│        │ • Normalization │      │
│  └─────────────────┘        └────────┬────────┘        └─────────────────┘      │
│                                      │                                           │
│           ┌──────────────────────────┴──────────────────────────┐               │
│           │ Valid                                    Invalid    │               │
│           ▼                                                     ▼               │
│  ┌─────────────────┐                                   ┌─────────────────┐      │
│  │     Loader      │                                   │   Quarantine    │      │
│  │ • Upsert logic  │                                   │ • Store invalid │      │
│  │ • Bulk insert   │                                   │ • Track errors  │      │
│  │ • Transaction   │                                   │ • Notify        │      │
│  │   management    │                                   │ • Reprocess     │      │
│  └─────────────────┘                                   └─────────────────┘      │
└─────────────────────────────────────────────────────────────────────────────────┘
                                     │ Depends on
                                     ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                          internal/rules [Rule Engine]                            │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐              │
│  │   SchemaRules    │  │  BusinessRules   │  │ ReferentialRules │              │
│  │ • Required fields│  │ • Amount limits  │  │ • FK validation  │              │
│  │ • Data types     │  │ • Date ranges    │  │ • Lookup tables  │              │
│  │ • Format/pattern │  │ • Custom logic   │  │ • Cross-entity   │              │
│  └──────────────────┘  └──────────────────┘  └──────────────────┘              │
└─────────────────────────────────────────────────────────────────────────────────┘
                                     │ Uses
                                     ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                          internal/repository [Data Access]                       │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐              │
│  │  StagingRepo     │  │  QuarantineRepo  │  │    AuditRepo     │              │
│  │ • InsertBatch    │  │ • Create         │  │ • LogOperation   │              │
│  │ • GetByBatchID   │  │ • GetPending     │  │ • RecordLineage  │              │
│  │ • UpdateStatus   │  │ • ApplyCorrection│  │ • GetHistory     │              │
│  └──────────────────┘  └──────────────────┘  └──────────────────┘              │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## Level 4: Quarantine State Machine

```
                                  ┌──────────┐
                                  │ PENDING  │◄─────────────────────────┐
                                  └────┬─────┘                          │
                                       │                                │
                              Assign to│steward                         │Revalidation
                                       ▼                                │failed
                                  ┌──────────┐                          │
                                  │IN_REVIEW │                          │
                                  └────┬─────┘                          │
                                       │                                │
                     ┌─────────────────┼─────────────────┐              │
                     │                 │                 │              │
               Apply │           Reject│            Auto-│correct       │
            correction                 │                 │              │
                     ▼                 ▼                 │              │
              ┌──────────┐      ┌──────────┐             │              │
              │CORRECTED │      │ REJECTED │             │              │
              └────┬─────┘      └──────────┘             │              │
                   │                                     │              │
          Trigger  │revalidation                        │              │
                   ▼                                     │              │
              ┌────────────┐                             │              │
              │REVALIDATING│◄────────────────────────────┘              │
              └────┬───────┘                                            │
                   │                                                    │
         ┌─────────┴─────────┐                                          │
         │                   │                                          │
    Validation          Validation                                      │
    passed              failed                                          │
         │                   │                                          │
         ▼                   └──────────────────────────────────────────┘
    ┌──────────┐
    │ RESOLVED │ ──────▶ [Load to TARGET SYSTEM]
    └──────────┘
```
