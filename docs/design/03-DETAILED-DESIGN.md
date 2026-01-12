# Detailed Design - Data Migration (Quarantine and Correct)

## Database Schema

### Staging Database

```sql
-- Schema for extracted legacy data
CREATE SCHEMA staging;
GO

-- Batch tracking
CREATE TABLE staging.MigrationBatch (
    BatchID UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    EntityType VARCHAR(50) NOT NULL,
    StartedAt DATETIME2 DEFAULT GETUTCDATE(),
    CompletedAt DATETIME2,
    Status VARCHAR(20) DEFAULT 'RUNNING',
    TotalRecords INT DEFAULT 0,
    ProcessedRecords INT DEFAULT 0,
    ValidRecords INT DEFAULT 0,
    QuarantinedRecords INT DEFAULT 0,
    ErrorMessage NVARCHAR(MAX),
    CONSTRAINT CK_Batch_Status CHECK (Status IN ('RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED'))
);
GO

-- Generic staging table (one per entity type)
CREATE TABLE staging.Accounts (
    StagingID UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    SourceID VARCHAR(50) NOT NULL,
    RawData NVARCHAR(MAX) NOT NULL,
    ExtractedAt DATETIME2 DEFAULT GETUTCDATE(),
    ProcessingStatus VARCHAR(20) DEFAULT 'PENDING',
    CONSTRAINT FK_Staging_Accounts_Batch FOREIGN KEY (BatchID) 
        REFERENCES staging.MigrationBatch(BatchID),
    CONSTRAINT UQ_Staging_Accounts UNIQUE (BatchID, SourceID)
);
GO

CREATE INDEX IX_Staging_Accounts_Status ON staging.Accounts(ProcessingStatus);
CREATE INDEX IX_Staging_Accounts_BatchID ON staging.Accounts(BatchID);
GO

-- Checkpoint for resumable extraction
CREATE TABLE staging.ExtractionCheckpoint (
    EntityType VARCHAR(50) PRIMARY KEY,
    LastProcessedID VARCHAR(100),
    LastProcessedTimestamp DATETIME2,
    LastBatchID UNIQUEIDENTIFIER,
    UpdatedAt DATETIME2 DEFAULT GETUTCDATE()
);
GO
```

### Quarantine Database

```sql
-- Schema for invalid records
CREATE SCHEMA quarantine;
GO

-- Main quarantine table
CREATE TABLE quarantine.QuarantinedRecords (
    QuarantineID UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    SourceTable VARCHAR(100) NOT NULL,
    SourceID VARCHAR(50) NOT NULL,
    RawData NVARCHAR(MAX) NOT NULL,
    CorrectedData NVARCHAR(MAX),
    ValidationErrors NVARCHAR(MAX) NOT NULL,
    Status VARCHAR(20) DEFAULT 'PENDING',
    Severity VARCHAR(10) DEFAULT 'ERROR',
    AttemptCount INT DEFAULT 1,
    MaxAttempts INT DEFAULT 3,
    CreatedAt DATETIME2 DEFAULT GETUTCDATE(),
    UpdatedAt DATETIME2 DEFAULT GETUTCDATE(),
    AssignedTo VARCHAR(100),
    ReviewedBy VARCHAR(100),
    ReviewedAt DATETIME2,
    CorrectedBy VARCHAR(100),
    CorrectedAt DATETIME2,
    ResolvedAt DATETIME2,
    Notes NVARCHAR(MAX),
    CONSTRAINT CK_Quarantine_Status CHECK (
        Status IN ('PENDING', 'IN_REVIEW', 'CORRECTED', 'REVALIDATING', 'RESOLVED', 'REJECTED')
    ),
    CONSTRAINT CK_Quarantine_Severity CHECK (Severity IN ('ERROR', 'WARNING')),
    CONSTRAINT UQ_Quarantine_Source UNIQUE (SourceTable, SourceID, BatchID)
);
GO

CREATE INDEX IX_Quarantine_Status ON quarantine.QuarantinedRecords(Status);
CREATE INDEX IX_Quarantine_SourceTable ON quarantine.QuarantinedRecords(SourceTable);
CREATE INDEX IX_Quarantine_CreatedAt ON quarantine.QuarantinedRecords(CreatedAt);
CREATE INDEX IX_Quarantine_AssignedTo ON quarantine.QuarantinedRecords(AssignedTo) WHERE AssignedTo IS NOT NULL;
GO

-- Correction history for audit trail
CREATE TABLE quarantine.CorrectionHistory (
    HistoryID UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    QuarantineID UNIQUEIDENTIFIER NOT NULL,
    PreviousData NVARCHAR(MAX),
    CorrectedData NVARCHAR(MAX) NOT NULL,
    CorrectedBy VARCHAR(100) NOT NULL,
    CorrectedAt DATETIME2 DEFAULT GETUTCDATE(),
    CorrectionType VARCHAR(50) NOT NULL,
    ValidationResult VARCHAR(20),
    Notes NVARCHAR(MAX),
    CONSTRAINT FK_History_Quarantine FOREIGN KEY (QuarantineID) 
        REFERENCES quarantine.QuarantinedRecords(QuarantineID),
    CONSTRAINT CK_CorrectionType CHECK (
        CorrectionType IN ('MANUAL', 'AUTO_RULE', 'BULK', 'API')
    )
);
GO

CREATE INDEX IX_History_QuarantineID ON quarantine.CorrectionHistory(QuarantineID);
GO

-- Auto-correction rules
CREATE TABLE quarantine.AutoCorrectionRules (
    RuleID UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    RuleName VARCHAR(100) NOT NULL,
    EntityType VARCHAR(50) NOT NULL,
    ErrorPattern VARCHAR(200) NOT NULL,
    CorrectionLogic NVARCHAR(MAX) NOT NULL,
    IsActive BIT DEFAULT 1,
    Priority INT DEFAULT 100,
    CreatedAt DATETIME2 DEFAULT GETUTCDATE(),
    CreatedBy VARCHAR(100) NOT NULL,
    CONSTRAINT UQ_AutoRule_Name UNIQUE (RuleName)
);
GO
```

### Audit Database

```sql
-- Schema for migration tracking
CREATE SCHEMA audit;
GO

-- Detailed operation log
CREATE TABLE audit.MigrationLog (
    LogID UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    EntityType VARCHAR(50) NOT NULL,
    SourceID VARCHAR(50),
    Operation VARCHAR(20) NOT NULL,
    Status VARCHAR(20) NOT NULL,
    Details NVARCHAR(MAX),
    ErrorMessage NVARCHAR(MAX),
    ExecutedAt DATETIME2 DEFAULT GETUTCDATE(),
    DurationMs INT,
    CorrelationID UNIQUEIDENTIFIER,
    CONSTRAINT CK_Log_Operation CHECK (
        Operation IN ('EXTRACT', 'VALIDATE', 'TRANSFORM', 'LOAD', 'QUARANTINE', 'CORRECT', 'REVALIDATE')
    ),
    CONSTRAINT CK_Log_Status CHECK (Status IN ('SUCCESS', 'FAILED', 'SKIPPED', 'PARTIAL'))
);
GO

CREATE INDEX IX_Log_BatchID ON audit.MigrationLog(BatchID);
CREATE INDEX IX_Log_ExecutedAt ON audit.MigrationLog(ExecutedAt);
CREATE INDEX IX_Log_CorrelationID ON audit.MigrationLog(CorrelationID) WHERE CorrelationID IS NOT NULL;
GO

-- Data lineage tracking
CREATE TABLE audit.DataLineage (
    LineageID UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    SourceSystem VARCHAR(50) NOT NULL,
    SourceTable VARCHAR(100) NOT NULL,
    SourceID VARCHAR(50) NOT NULL,
    TargetSystem VARCHAR(50) NOT NULL,
    TargetTable VARCHAR(100) NOT NULL,
    TargetID VARCHAR(50) NOT NULL,
    MigratedAt DATETIME2 DEFAULT GETUTCDATE(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    TransformationApplied NVARCHAR(MAX),
    Checksum VARCHAR(64)
);
GO

CREATE INDEX IX_Lineage_Source ON audit.DataLineage(SourceTable, SourceID);
CREATE INDEX IX_Lineage_Target ON audit.DataLineage(TargetTable, TargetID);
GO

-- Migration statistics
CREATE TABLE audit.MigrationStats (
    StatsID UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    EntityType VARCHAR(50) NOT NULL,
    MetricName VARCHAR(50) NOT NULL,
    MetricValue DECIMAL(18,4) NOT NULL,
    RecordedAt DATETIME2 DEFAULT GETUTCDATE()
);
GO
```

---

## Go Project Structure

```
migrator/
├── cmd/
│   └── migrator/
│       └── main.go                 # CLI entry point
├── internal/
│   ├── config/
│   │   ├── config.go               # Configuration loading
│   │   └── validation.go           # Config validation
│   ├── migration/
│   │   ├── orchestrator.go         # Pipeline orchestration
│   │   ├── extractor.go            # Data extraction
│   │   ├── validator.go            # Validation logic
│   │   ├── transformer.go          # Data transformation
│   │   ├── loader.go               # Target loading
│   │   └── quarantine.go           # Quarantine handling
│   ├── rules/
│   │   ├── engine.go               # Rule engine
│   │   ├── schema.go               # Schema validation
│   │   ├── business.go             # Business rules
│   │   ├── referential.go          # Referential integrity
│   │   └── loader.go               # YAML rule loading
│   ├── repository/
│   │   ├── staging.go              # Staging DB operations
│   │   ├── quarantine.go           # Quarantine DB operations
│   │   ├── audit.go                # Audit logging
│   │   └── target.go               # Target DB operations
│   ├── models/
│   │   ├── record.go               # Data models
│   │   ├── quarantine.go           # Quarantine models
│   │   ├── validation.go           # Validation models
│   │   └── batch.go                # Batch models
│   └── metrics/
│       └── prometheus.go           # Metrics collection
├── pkg/
│   └── sqlserver/
│       └── client.go               # SQL Server client
├── configs/
│   ├── rules/
│   │   ├── accounts.yaml           # Account rules
│   │   ├── customers.yaml          # Customer rules
│   │   └── transactions.yaml       # Transaction rules
│   └── migration.yaml              # Main config
├── deployments/
│   └── airflow/
│       └── dags/
│           ├── migration_dag.py
│           └── correction_dag.py
├── go.mod
└── go.sum
```

---

## Core Go Interfaces

```go
// internal/migration/interfaces.go

package migration

import (
    "context"
    "github.com/google/uuid"
)

// Extractor extracts data from legacy system
type Extractor interface {
    Extract(ctx context.Context, config ExtractConfig) (*BatchResult, error)
    GetCheckpoint(ctx context.Context, entityType string) (*Checkpoint, error)
    SaveCheckpoint(ctx context.Context, checkpoint *Checkpoint) error
}

// Validator validates records against rules
type Validator interface {
    Validate(ctx context.Context, batchID uuid.UUID) (*ValidationResult, error)
    ValidateRecord(ctx context.Context, record *Record) ([]ValidationError, error)
}

// Transformer transforms valid records to target schema
type Transformer interface {
    Transform(ctx context.Context, batchID uuid.UUID) error
    TransformRecord(ctx context.Context, record *Record) (*TransformedRecord, error)
}

// Loader loads transformed records to target system
type Loader interface {
    Load(ctx context.Context, batchID uuid.UUID) (*LoadResult, error)
    LoadRecord(ctx context.Context, record *TransformedRecord) error
}

// QuarantineHandler manages quarantined records
type QuarantineHandler interface {
    Quarantine(ctx context.Context, record *Record, errors []ValidationError) error
    GetPending(ctx context.Context, filter QuarantineFilter) ([]*QuarantineRecord, error)
    ApplyCorrection(ctx context.Context, id uuid.UUID, correction *Correction) error
    Revalidate(ctx context.Context, id uuid.UUID) (*ValidationResult, error)
    Resolve(ctx context.Context, id uuid.UUID) error
}

// RuleEngine executes validation rules
type RuleEngine interface {
    LoadRules(ctx context.Context, entityType string) error
    Execute(ctx context.Context, record *Record) ([]ValidationError, error)
    GetRules(entityType string) []Rule
}
```

---

## Validation Rules Configuration

```yaml
# configs/rules/accounts.yaml
entity: accounts
version: "1.0"

rules:
  schema:
    - field: account_number
      type: string
      required: true
      pattern: "^[0-9]{10}$"
      message: "Account number must be 10 digits"
      
    - field: balance
      type: decimal
      required: true
      min: 0
      precision: 2
      message: "Balance must be non-negative with 2 decimal places"
      
    - field: status
      type: string
      required: true
      enum: ["ACTIVE", "CLOSED", "SUSPENDED", "DORMANT"]
      message: "Invalid account status"
      
    - field: open_date
      type: date
      required: true
      max: "now"
      message: "Open date cannot be in the future"
      
    - field: customer_id
      type: string
      required: true
      pattern: "^CUS-[0-9]{6}$"
      message: "Invalid customer ID format"

  business:
    - name: balance_status_consistency
      description: "Closed accounts must have zero balance"
      condition: "status == 'CLOSED' && balance != 0"
      severity: error
      message: "Closed account has non-zero balance"
      suggestion: "Set balance to 0 or verify account status"
      
    - name: dormant_account_age
      description: "Dormant accounts must be inactive for 12+ months"
      condition: "status == 'DORMANT' && days_since(last_activity_date) < 365"
      severity: warning
      message: "Account marked dormant but has recent activity"
      suggestion: "Verify dormancy criteria or update status"
      
    - name: suspended_requires_reason
      description: "Suspended accounts must have suspension reason"
      condition: "status == 'SUSPENDED' && suspension_reason == ''"
      severity: error
      message: "Suspended account missing suspension reason"
      suggestion: "Provide suspension reason or update status"

  referential:
    - name: customer_exists
      description: "Customer ID must exist in customers table"
      foreign_key:
        field: customer_id
        references:
          table: customers
          field: id
      severity: error
      message: "Customer not found"
      
    - name: branch_valid
      description: "Branch code must be valid"
      lookup:
        field: branch_code
        table: branches
        field: code
      severity: error
      message: "Invalid branch code"

auto_corrections:
  - name: pad_account_number
    error_pattern: "Account number must be 10 digits"
    condition: "len(account_number) < 10 && is_numeric(account_number)"
    action: "pad_left(account_number, 10, '0')"
    
  - name: default_closed_balance
    error_pattern: "Closed account has non-zero balance"
    condition: "status == 'CLOSED' && balance < 0.01"
    action: "set(balance, 0)"
```

---

## Airflow DAG Implementation

```python
# deployments/airflow/dags/migration_dag.py

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

default_args = {
    'owner': 'data-migration',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

MIGRATOR_CMD = '/opt/migrator/bin/migrator'
ENTITIES = ['accounts', 'customers', 'transactions']

with DAG(
    'data_migration_main',
    default_args=default_args,
    description='Main data migration pipeline with quarantine',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['migration', 'etl'],
) as dag:

    # Extract Task Group
    with TaskGroup('extract') as extract_group:
        for entity in ENTITIES:
            BashOperator(
                task_id=f'extract_{entity}',
                bash_command=f'{MIGRATOR_CMD} extract --entity={entity} --batch-size=10000',
            )

    # Validate Task Group
    with TaskGroup('validate') as validate_group:
        for entity in ENTITIES:
            BashOperator(
                task_id=f'validate_{entity}',
                bash_command=f'{MIGRATOR_CMD} validate --entity={entity}',
            )

    # Quarantine notifications
    def check_quarantine_count(**context):
        hook = MsSqlHook(mssql_conn_id='quarantine_db')
        result = hook.get_first(
            "SELECT COUNT(*) FROM quarantine.QuarantinedRecords WHERE Status = 'PENDING'"
        )
        return result[0] if result else 0

    quarantine_check = PythonOperator(
        task_id='check_quarantine',
        python_callable=check_quarantine_count,
    )

    notify_quarantine = BashOperator(
        task_id='notify_quarantine',
        bash_command=f'{MIGRATOR_CMD} notify --type=quarantine',
    )

    # Transform Task Group
    with TaskGroup('transform') as transform_group:
        for entity in ENTITIES:
            BashOperator(
                task_id=f'transform_{entity}',
                bash_command=f'{MIGRATOR_CMD} transform --entity={entity}',
            )

    # Load Task Group
    with TaskGroup('load') as load_group:
        for entity in ENTITIES:
            BashOperator(
                task_id=f'load_{entity}',
                bash_command=f'{MIGRATOR_CMD} load --entity={entity}',
            )

    # Finalize
    generate_report = BashOperator(
        task_id='generate_report',
        bash_command=f'{MIGRATOR_CMD} report --format=json',
    )

    cleanup = BashOperator(
        task_id='cleanup_staging',
        bash_command=f'{MIGRATOR_CMD} cleanup --retain-days=7',
    )

    # DAG flow
    extract_group >> validate_group >> [quarantine_check, transform_group]
    quarantine_check >> notify_quarantine
    transform_group >> load_group >> generate_report >> cleanup
```

---

## Correction Portal API

```go
// internal/api/handlers/quarantine.go

package handlers

import (
    "encoding/json"
    "net/http"
    
    "github.com/google/uuid"
)

type QuarantineHandler struct {
    service QuarantineService
}

// ListQuarantined returns paginated quarantine records
// GET /api/v1/quarantine?status=PENDING&entity=accounts&page=1&size=20
func (h *QuarantineHandler) ListQuarantined(w http.ResponseWriter, r *http.Request) {
    ctx := r.Context()
    
    filter := QuarantineFilter{
        Status:     r.URL.Query().Get("status"),
        EntityType: r.URL.Query().Get("entity"),
        Page:       parseIntOrDefault(r.URL.Query().Get("page"), 1),
        Size:       parseIntOrDefault(r.URL.Query().Get("size"), 20),
    }
    
    records, total, err := h.service.List(ctx, filter)
    if err != nil {
        respondError(w, http.StatusInternalServerError, "Failed to fetch records")
        return
    }
    
    respondJSON(w, http.StatusOK, PagedResponse{
        Data:       records,
        Page:       filter.Page,
        Size:       filter.Size,
        TotalCount: total,
    })
}

// GetQuarantined returns a single quarantine record
// GET /api/v1/quarantine/{id}
func (h *QuarantineHandler) GetQuarantined(w http.ResponseWriter, r *http.Request) {
    ctx := r.Context()
    id, err := uuid.Parse(r.PathValue("id"))
    if err != nil {
        respondError(w, http.StatusBadRequest, "Invalid ID format")
        return
    }
    
    record, err := h.service.Get(ctx, id)
    if err != nil {
        respondError(w, http.StatusNotFound, "Record not found")
        return
    }
    
    respondJSON(w, http.StatusOK, record)
}

// ApplyCorrection applies correction to a quarantine record
// POST /api/v1/quarantine/{id}/correct
func (h *QuarantineHandler) ApplyCorrection(w http.ResponseWriter, r *http.Request) {
    ctx := r.Context()
    id, err := uuid.Parse(r.PathValue("id"))
    if err != nil {
        respondError(w, http.StatusBadRequest, "Invalid ID format")
        return
    }
    
    var req CorrectionRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        respondError(w, http.StatusBadRequest, "Invalid request body")
        return
    }
    
    // Get user from context (set by auth middleware)
    userID := getUserID(ctx)
    
    result, err := h.service.ApplyCorrection(ctx, id, &Correction{
        CorrectedData: req.CorrectedData,
        CorrectedBy:   userID,
        Notes:         req.Notes,
    })
    if err != nil {
        respondError(w, http.StatusInternalServerError, "Failed to apply correction")
        return
    }
    
    respondJSON(w, http.StatusOK, result)
}

// Revalidate triggers revalidation of a corrected record
// POST /api/v1/quarantine/{id}/revalidate
func (h *QuarantineHandler) Revalidate(w http.ResponseWriter, r *http.Request) {
    ctx := r.Context()
    id, err := uuid.Parse(r.PathValue("id"))
    if err != nil {
        respondError(w, http.StatusBadRequest, "Invalid ID format")
        return
    }
    
    result, err := h.service.Revalidate(ctx, id)
    if err != nil {
        respondError(w, http.StatusInternalServerError, "Revalidation failed")
        return
    }
    
    respondJSON(w, http.StatusOK, result)
}

// BulkCorrect applies correction rule to multiple records
// POST /api/v1/quarantine/bulk-correct
func (h *QuarantineHandler) BulkCorrect(w http.ResponseWriter, r *http.Request) {
    ctx := r.Context()
    
    var req BulkCorrectionRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        respondError(w, http.StatusBadRequest, "Invalid request body")
        return
    }
    
    userID := getUserID(ctx)
    
    result, err := h.service.BulkCorrect(ctx, req.RuleID, req.Filter, userID)
    if err != nil {
        respondError(w, http.StatusInternalServerError, "Bulk correction failed")
        return
    }
    
    respondJSON(w, http.StatusOK, result)
}
```
