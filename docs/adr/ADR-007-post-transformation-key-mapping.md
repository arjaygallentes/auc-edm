# ADR-007: Post-Transformation Foreign Key Mapping Strategy

## Status

**Proposed**

## Context

During the data migration process, primary keys from source tables may be transformed into different values in the target system. Common scenarios include:

1. **Key Format Changes**: Source keys like `ACC-12345` transformed to UUIDs `550e8400-e29b-41d4-...`
2. **Sequence Regeneration**: Source auto-increment IDs replaced with new sequence values
3. **Key Consolidation**: Multiple source columns combined into single target key
4. **Composite Key Decomposition**: Composite keys broken into individual columns with lookup references

This creates a fundamental challenge: **How do foreign key columns in child tables get updated to reference the correct new keys when the source keys no longer exist in the final table structure?**

### Problem Illustration

```
BEFORE MIGRATION (Source System)
═══════════════════════════════════════════════════════════════════════════════

┌─────────────────────────────────┐     ┌─────────────────────────────────────┐
│ accounts (Parent)               │     │ transactions (Child)                │
├─────────────────────────────────┤     ├─────────────────────────────────────┤
│ account_id: ACC-00001234  (PK)  │◄────│ account_id: ACC-00001234  (FK)      │
│ account_number: 1234567890      │     │ transaction_id: TXN-000000001       │
│ customer_id: CUS-001234         │     │ amount: 150.00                      │
│ ...                             │     │ ...                                 │
└─────────────────────────────────┘     └─────────────────────────────────────┘


AFTER TRANSFORMATION (Target System) - PROBLEM!
═══════════════════════════════════════════════════════════════════════════════

┌─────────────────────────────────┐     ┌─────────────────────────────────────┐
│ accounts (Parent)               │     │ transactions (Child)                │
├─────────────────────────────────┤     ├─────────────────────────────────────┤
│ account_id: 550e8400-e29b-...   │  ?  │ account_id: ACC-00001234  (BROKEN!) │
│ account_number: 1234567890      │◄────│ transaction_id: a1b2c3d4-...        │
│ customer_id: c7d8e9f0-...       │     │ amount: 150.00                      │
│ ...                             │     │ ...                                 │
└─────────────────────────────────┘     └─────────────────────────────────────┘
           │
           └── Source key "ACC-00001234" no longer exists!
               How do we update transactions.account_id?
```

### Complex Scenarios

#### Scenario 1: Multiple Foreign Key Columns

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ transfers (Source)                                                          │
├─────────────────────────────────────────────────────────────────────────────┤
│ transfer_id      │ from_account_id  │ to_account_id    │ amount   │ date    │
├──────────────────┼──────────────────┼──────────────────┼──────────┼─────────┤
│ XFER-001         │ ACC-00001234     │ ACC-00005678     │ 1000.00  │ 2024-01 │
│ XFER-002         │ ACC-00005678     │ ACC-00009012     │ 500.00   │ 2024-01 │
└──────────────────┴──────────────────┴──────────────────┴──────────┴─────────┘
                          │                    │
                          ▼                    ▼
              Both columns need independent FK resolution
```

#### Scenario 2: Composite Foreign Key

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ branch_employees (Source)                                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│ employee_id │ region_code │ branch_code │ department_code │ role           │
├─────────────┼─────────────┼─────────────┼─────────────────┼────────────────┤
│ EMP-001     │ WEST        │ BR-001      │ DEPT-01         │ Manager        │
│ EMP-002     │ WEST        │ BR-001      │ DEPT-02         │ Analyst        │
└─────────────┴─────────────┴─────────────┴─────────────────┴────────────────┘
                    │             │              │
                    └──────┬──────┘              │
                           │                     │
              Composite FK to branches    Single FK to departments
              (region_code + branch_code) 
                           │
                           ▼
                    Target: Single branch_id FK
```

#### Scenario 3: Self-Referential Foreign Key

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ employees (Source)                                                          │
├─────────────────────────────────────────────────────────────────────────────┤
│ employee_id  │ name         │ manager_id   │ department                     │
├──────────────┼──────────────┼──────────────┼────────────────────────────────┤
│ EMP-001      │ Alice Smith  │ NULL         │ Executive                      │
│ EMP-002      │ Bob Jones    │ EMP-001      │ Engineering                    │
│ EMP-003      │ Carol White  │ EMP-002      │ Engineering                    │
└──────────────┴──────────────┴──────────────┴────────────────────────────────┘
       │                            │
       └────────────────────────────┘
              Self-reference: manager_id → employee_id
              Both columns get new keys!
```

### Design Constraints

1. **High Volume**: Tier 1 tables have 300M+ rows; FK updates must be efficient
2. **Referential Integrity**: Cannot break FK constraints during update process
3. **Idempotency**: Process must be resumable after failures
4. **Audit Trail**: All key transformations must be traceable
5. **No Source Modification**: Cannot add columns to source tables

---

## Decision

We will implement a **Key Mapping Registry with Deferred FK Resolution** pattern consisting of four components:

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    POST-TRANSFORMATION KEY MAPPING FLOW                      │
└─────────────────────────────────────────────────────────────────────────────┘

    TRANSFORM PHASE                          POST-LOAD PHASE
   ┌────────────────┐                      ┌────────────────────┐
   │                │                      │                    │
   │  ┌──────────┐  │                      │  ┌──────────────┐  │
   │  │ Transform│  │                      │  │FK Resolver   │  │
   │  │ Record   │  │                      │  │              │  │
   │  └────┬─────┘  │                      │  │ 1. Load FK   │  │
   │       │        │                      │  │    Config    │  │
   │       ▼        │                      │  │              │  │
   │  ┌──────────┐  │    ┌──────────────┐  │  │ 2. Build     │  │
   │  │ Generate │  │───▶│ KEY MAPPING  │──│─▶│    Lookup    │  │
   │  │ New Key  │  │    │   REGISTRY   │  │  │    Cache     │  │
   │  └────┬─────┘  │    │              │  │  │              │  │
   │       │        │    │ Source→Target│  │  │ 3. Batch     │  │
   │       ▼        │    │ Key Mappings │  │  │    Update    │  │
   │  ┌──────────┐  │    └──────────────┘  │  │    FKs       │  │
   │  │ Store    │  │                      │  │              │  │
   │  │ Mapping  │  │                      │  │ 4. Verify    │  │
   │  └──────────┘  │                      │  │    Integrity │  │
   │                │                      │  └──────────────┘  │
   └────────────────┘                      └────────────────────┘
```

### Component 1: Key Mapping Registry

**Purpose**: Store source-to-target key mappings generated during transformation.

```sql
-- Schema for key mappings
CREATE SCHEMA keymapping;
GO

-- Primary key mapping table
CREATE TABLE keymapping.KeyMappings (
    MappingID BIGINT IDENTITY(1,1) PRIMARY KEY,
    EntityName VARCHAR(100) NOT NULL,           -- e.g., 'accounts', 'customers'
    SourceKeyType VARCHAR(20) NOT NULL,         -- 'SIMPLE' or 'COMPOSITE'
    SourceKeyValue VARCHAR(500) NOT NULL,       -- Single key or JSON for composite
    TargetKeyValue VARCHAR(500) NOT NULL,       -- New key value
    BatchID UNIQUEIDENTIFIER NOT NULL,
    CreatedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    
    INDEX IX_KeyMapping_Entity_Source (EntityName, SourceKeyValue),
    INDEX IX_KeyMapping_BatchID (BatchID)
) WITH (DATA_COMPRESSION = PAGE);
GO

-- Composite key component table (for multi-column source keys)
CREATE TABLE keymapping.CompositeKeyComponents (
    ComponentID BIGINT IDENTITY(1,1) PRIMARY KEY,
    MappingID BIGINT NOT NULL,
    ColumnName VARCHAR(100) NOT NULL,
    ColumnValue VARCHAR(200) NOT NULL,
    ColumnOrder INT NOT NULL,
    
    CONSTRAINT FK_Component_Mapping FOREIGN KEY (MappingID) 
        REFERENCES keymapping.KeyMappings(MappingID),
    INDEX IX_Composite_Lookup (MappingID, ColumnOrder)
);
GO

-- Example data for simple key:
-- MappingID | EntityName | SourceKeyType | SourceKeyValue | TargetKeyValue
-- 1         | accounts   | SIMPLE        | ACC-00001234   | 550e8400-e29b-...

-- Example data for composite key:
-- MappingID | EntityName | SourceKeyType | SourceKeyValue              | TargetKeyValue
-- 2         | branches   | COMPOSITE     | {"region":"WEST","code":"001"} | b1c2d3e4-...
```

### Component 2: Foreign Key Relationship Configuration

**Purpose**: Define how source FK columns map to target FK columns, including composite key handling.

```yaml
# configs/key_mappings/relationships.yaml
version: "1.0"

# Foreign key relationship definitions
relationships:

  #############################################################################
  # SIMPLE FK: Single source column → Single target column
  #############################################################################
  
  - name: transactions_to_accounts
    description: "Transaction account reference"
    child_entity: transactions
    parent_entity: accounts
    type: SIMPLE
    
    source:
      column: account_id
      
    target:
      column: account_id
      
    resolution:
      strategy: REGISTRY_LOOKUP     # Look up in KeyMappings table
      null_handling: REJECT         # REJECT, SET_NULL, or DEFAULT
      not_found_handling: QUARANTINE
      
  - name: transactions_to_customers
    description: "Transaction customer reference"
    child_entity: transactions
    parent_entity: customers
    type: SIMPLE
    
    source:
      column: customer_id
      
    target:
      column: customer_id
      
    resolution:
      strategy: REGISTRY_LOOKUP
      null_handling: PRESERVE       # Keep NULL if source was NULL
      not_found_handling: QUARANTINE

  #############################################################################
  # MULTIPLE FK: Same table, multiple FK columns to same parent
  #############################################################################
  
  - name: transfers_from_account
    description: "Transfer source account"
    child_entity: transfers
    parent_entity: accounts
    type: SIMPLE
    
    source:
      column: from_account_id
      
    target:
      column: from_account_id
      
    resolution:
      strategy: REGISTRY_LOOKUP
      not_found_handling: QUARANTINE
      
  - name: transfers_to_account
    description: "Transfer destination account"  
    child_entity: transfers
    parent_entity: accounts
    type: SIMPLE
    
    source:
      column: to_account_id
      
    target:
      column: to_account_id
      
    resolution:
      strategy: REGISTRY_LOOKUP
      not_found_handling: QUARANTINE

  #############################################################################
  # COMPOSITE FK: Multiple source columns → Single target column
  #############################################################################
  
  - name: employees_to_branches
    description: "Employee branch assignment via composite key"
    child_entity: employees
    parent_entity: branches
    type: COMPOSITE_TO_SIMPLE
    
    source:
      columns:
        - name: region_code
          order: 1
        - name: branch_code  
          order: 2
          
    target:
      column: branch_id
      
    resolution:
      strategy: COMPOSITE_REGISTRY_LOOKUP
      # Lookup key is JSON: {"region_code":"WEST","branch_code":"BR-001"}
      null_handling: REJECT
      not_found_handling: QUARANTINE

  #############################################################################
  # SELF-REFERENTIAL FK: Same table PK and FK both transformed
  #############################################################################
  
  - name: employees_to_manager
    description: "Employee manager self-reference"
    child_entity: employees
    parent_entity: employees        # Self-reference
    type: SELF_REFERENTIAL
    
    source:
      fk_column: manager_id
      pk_column: employee_id        # For context
      
    target:
      fk_column: manager_id
      pk_column: employee_id
      
    resolution:
      strategy: REGISTRY_LOOKUP
      null_handling: PRESERVE       # Root managers have NULL
      not_found_handling: SET_NULL  # Orphan employees get NULL manager

  #############################################################################
  # COMPOSITE FK: Multiple source columns → Multiple target columns
  #############################################################################
  
  - name: order_items_to_products
    description: "Order item product reference with variant"
    child_entity: order_items
    parent_entity: products
    type: COMPOSITE_TO_COMPOSITE
    
    source:
      columns:
        - name: product_code
          order: 1
        - name: variant_code
          order: 2
          
    target:
      columns:
        - name: product_id
          order: 1
        - name: variant_id
          order: 2
          
    resolution:
      strategy: COMPOSITE_REGISTRY_LOOKUP
      not_found_handling: QUARANTINE
```

### Component 3: Transform Phase Key Registration

**Purpose**: During transformation, register every key mapping in the registry.

```go
// internal/migration/key_registry.go

package migration

import (
    "context"
    "database/sql"
    "encoding/json"
    "fmt"

    "github.com/google/uuid"
)

type KeyType string

const (
    KeyTypeSimple    KeyType = "SIMPLE"
    KeyTypeComposite KeyType = "COMPOSITE"
)

type KeyMapping struct {
    EntityName     string
    SourceKeyType  KeyType
    SourceKeyValue string          // For simple keys
    SourceKeyParts map[string]string // For composite keys
    TargetKeyValue string
    BatchID        uuid.UUID
}

type KeyMappingRegistry interface {
    // RegisterMapping stores a source→target key mapping
    RegisterMapping(ctx context.Context, mapping *KeyMapping) error
    
    // RegisterBatch stores multiple mappings in a single transaction
    RegisterBatch(ctx context.Context, mappings []*KeyMapping) error
    
    // LookupSimple finds target key for a simple source key
    LookupSimple(ctx context.Context, entityName, sourceKey string) (string, error)
    
    // LookupComposite finds target key for a composite source key
    LookupComposite(ctx context.Context, entityName string, sourceKeyParts map[string]string) (string, error)
    
    // BuildLookupCache loads mappings into memory for fast access
    BuildLookupCache(ctx context.Context, entityName string) (*KeyLookupCache, error)
}

// KeyLookupCache provides in-memory lookup for high-volume FK resolution
type KeyLookupCache struct {
    entityName   string
    simpleKeys   map[string]string            // sourceKey → targetKey
    compositeKeys map[string]string           // JSON(sourceKeyParts) → targetKey
}

func (c *KeyLookupCache) Lookup(sourceKey string) (string, bool) {
    targetKey, found := c.simpleKeys[sourceKey]
    return targetKey, found
}

func (c *KeyLookupCache) LookupComposite(parts map[string]string) (string, bool) {
    key, _ := json.Marshal(parts)
    targetKey, found := c.compositeKeys[string(key)]
    return targetKey, found
}

// Implementation
type sqlKeyMappingRegistry struct {
    db *sql.DB
}

func NewKeyMappingRegistry(db *sql.DB) KeyMappingRegistry {
    return &sqlKeyMappingRegistry{db: db}
}

func (r *sqlKeyMappingRegistry) RegisterMapping(ctx context.Context, m *KeyMapping) error {
    sourceValue := m.SourceKeyValue
    if m.SourceKeyType == KeyTypeComposite {
        jsonBytes, _ := json.Marshal(m.SourceKeyParts)
        sourceValue = string(jsonBytes)
    }
    
    _, err := r.db.ExecContext(ctx, `
        INSERT INTO keymapping.KeyMappings 
            (EntityName, SourceKeyType, SourceKeyValue, TargetKeyValue, BatchID)
        VALUES (@entity, @keyType, @sourceKey, @targetKey, @batchID)
    `,
        sql.Named("entity", m.EntityName),
        sql.Named("keyType", string(m.SourceKeyType)),
        sql.Named("sourceKey", sourceValue),
        sql.Named("targetKey", m.TargetKeyValue),
        sql.Named("batchID", m.BatchID),
    )
    return err
}

func (r *sqlKeyMappingRegistry) RegisterBatch(ctx context.Context, mappings []*KeyMapping) error {
    if len(mappings) == 0 {
        return nil
    }
    
    tx, err := r.db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()
    
    stmt, err := tx.PrepareContext(ctx, `
        INSERT INTO keymapping.KeyMappings 
            (EntityName, SourceKeyType, SourceKeyValue, TargetKeyValue, BatchID)
        VALUES (@entity, @keyType, @sourceKey, @targetKey, @batchID)
    `)
    if err != nil {
        return err
    }
    defer stmt.Close()
    
    for _, m := range mappings {
        sourceValue := m.SourceKeyValue
        if m.SourceKeyType == KeyTypeComposite {
            jsonBytes, _ := json.Marshal(m.SourceKeyParts)
            sourceValue = string(jsonBytes)
        }
        
        _, err = stmt.ExecContext(ctx,
            sql.Named("entity", m.EntityName),
            sql.Named("keyType", string(m.SourceKeyType)),
            sql.Named("sourceKey", sourceValue),
            sql.Named("targetKey", m.TargetKeyValue),
            sql.Named("batchID", m.BatchID),
        )
        if err != nil {
            return err
        }
    }
    
    return tx.Commit()
}

func (r *sqlKeyMappingRegistry) BuildLookupCache(ctx context.Context, entityName string) (*KeyLookupCache, error) {
    cache := &KeyLookupCache{
        entityName:    entityName,
        simpleKeys:    make(map[string]string),
        compositeKeys: make(map[string]string),
    }
    
    rows, err := r.db.QueryContext(ctx, `
        SELECT SourceKeyType, SourceKeyValue, TargetKeyValue
        FROM keymapping.KeyMappings
        WHERE EntityName = @entity
    `, sql.Named("entity", entityName))
    if err != nil {
        return nil, err
    }
    defer rows.Close()
    
    for rows.Next() {
        var keyType, sourceKey, targetKey string
        if err := rows.Scan(&keyType, &sourceKey, &targetKey); err != nil {
            return nil, err
        }
        
        if keyType == string(KeyTypeSimple) {
            cache.simpleKeys[sourceKey] = targetKey
        } else {
            cache.compositeKeys[sourceKey] = targetKey
        }
    }
    
    return cache, nil
}
```

### Component 4: Post-Load FK Resolver

**Purpose**: After child tables are loaded, resolve and update all FK columns.

```go
// internal/migration/fk_resolver.go

package migration

import (
    "context"
    "database/sql"
    "fmt"

    "github.com/google/uuid"
)

type FKResolutionStrategy string

const (
    StrategyRegistryLookup          FKResolutionStrategy = "REGISTRY_LOOKUP"
    StrategyCompositeRegistryLookup FKResolutionStrategy = "COMPOSITE_REGISTRY_LOOKUP"
)

type NotFoundHandling string

const (
    NotFoundQuarantine NotFoundHandling = "QUARANTINE"
    NotFoundSetNull    NotFoundHandling = "SET_NULL"
    NotFoundReject     NotFoundHandling = "REJECT"
)

type FKRelationship struct {
    Name            string
    ChildEntity     string
    ParentEntity    string
    Type            string              // SIMPLE, COMPOSITE_TO_SIMPLE, etc.
    SourceColumns   []ColumnMapping
    TargetColumns   []ColumnMapping
    Strategy        FKResolutionStrategy
    NotFoundHandling NotFoundHandling
}

type ColumnMapping struct {
    Name  string
    Order int
}

type FKResolver interface {
    // ResolveEntityFKs resolves all FKs for an entity
    ResolveEntityFKs(ctx context.Context, entityName string, batchID uuid.UUID) (*FKResolutionResult, error)
    
    // ResolveRelationship resolves a specific FK relationship
    ResolveRelationship(ctx context.Context, rel *FKRelationship, batchID uuid.UUID) (*FKResolutionResult, error)
}

type FKResolutionResult struct {
    EntityName        string
    RelationshipName  string
    TotalRecords      int64
    ResolvedRecords   int64
    QuarantinedRecords int64
    SetNullRecords    int64
    Errors            []FKResolutionError
}

type FKResolutionError struct {
    SourceID     string
    SourceFKValue string
    ErrorMessage string
}

type fkResolver struct {
    db           *sql.DB
    targetDB     *sql.DB
    keyRegistry  KeyMappingRegistry
    quarantine   QuarantineHandler
    relationships map[string][]*FKRelationship  // entityName → relationships
}

func NewFKResolver(
    db, targetDB *sql.DB, 
    keyRegistry KeyMappingRegistry,
    quarantine QuarantineHandler,
    relationships []*FKRelationship,
) FKResolver {
    // Build relationship map by child entity
    relMap := make(map[string][]*FKRelationship)
    for _, rel := range relationships {
        relMap[rel.ChildEntity] = append(relMap[rel.ChildEntity], rel)
    }
    
    return &fkResolver{
        db:           db,
        targetDB:     targetDB,
        keyRegistry:  keyRegistry,
        quarantine:   quarantine,
        relationships: relMap,
    }
}

func (r *fkResolver) ResolveEntityFKs(ctx context.Context, entityName string, batchID uuid.UUID) (*FKResolutionResult, error) {
    rels, exists := r.relationships[entityName]
    if !exists || len(rels) == 0 {
        return &FKResolutionResult{
            EntityName: entityName,
            TotalRecords: 0,
        }, nil
    }
    
    combinedResult := &FKResolutionResult{EntityName: entityName}
    
    for _, rel := range rels {
        result, err := r.ResolveRelationship(ctx, rel, batchID)
        if err != nil {
            return nil, fmt.Errorf("resolving %s: %w", rel.Name, err)
        }
        
        combinedResult.TotalRecords += result.TotalRecords
        combinedResult.ResolvedRecords += result.ResolvedRecords
        combinedResult.QuarantinedRecords += result.QuarantinedRecords
        combinedResult.SetNullRecords += result.SetNullRecords
        combinedResult.Errors = append(combinedResult.Errors, result.Errors...)
    }
    
    return combinedResult, nil
}

func (r *fkResolver) ResolveRelationship(ctx context.Context, rel *FKRelationship, batchID uuid.UUID) (*FKResolutionResult, error) {
    switch rel.Type {
    case "SIMPLE":
        return r.resolveSimpleFK(ctx, rel, batchID)
    case "COMPOSITE_TO_SIMPLE":
        return r.resolveCompositeToSimpleFK(ctx, rel, batchID)
    case "SELF_REFERENTIAL":
        return r.resolveSelfReferentialFK(ctx, rel, batchID)
    case "COMPOSITE_TO_COMPOSITE":
        return r.resolveCompositeToCompositeFK(ctx, rel, batchID)
    default:
        return nil, fmt.Errorf("unsupported relationship type: %s", rel.Type)
    }
}

func (r *fkResolver) resolveSimpleFK(ctx context.Context, rel *FKRelationship, batchID uuid.UUID) (*FKResolutionResult, error) {
    result := &FKResolutionResult{
        RelationshipName: rel.Name,
    }
    
    // Build lookup cache for parent entity
    cache, err := r.keyRegistry.BuildLookupCache(ctx, rel.ParentEntity)
    if err != nil {
        return nil, fmt.Errorf("building cache for %s: %w", rel.ParentEntity, err)
    }
    
    sourceCol := rel.SourceColumns[0].Name
    targetCol := rel.TargetColumns[0].Name
    
    // Batch update using cached lookups
    // This uses a MERGE statement for efficiency
    updateQuery := fmt.Sprintf(`
        WITH SourceKeys AS (
            SELECT DISTINCT %s AS SourceKey
            FROM target.%s
            WHERE %s IS NOT NULL
              AND BatchID = @batchID
        ),
        Mappings AS (
            SELECT km.SourceKeyValue, km.TargetKeyValue
            FROM keymapping.KeyMappings km
            WHERE km.EntityName = @parentEntity
        )
        UPDATE t
        SET t.%s = m.TargetKeyValue
        FROM target.%s t
        INNER JOIN Mappings m ON t.%s = m.SourceKeyValue
        WHERE t.BatchID = @batchID
    `,
        sourceCol, rel.ChildEntity, sourceCol,
        targetCol, rel.ChildEntity, sourceCol,
    )
    
    res, err := r.targetDB.ExecContext(ctx, updateQuery,
        sql.Named("batchID", batchID),
        sql.Named("parentEntity", rel.ParentEntity),
    )
    if err != nil {
        return nil, fmt.Errorf("updating FKs: %w", err)
    }
    
    rowsAffected, _ := res.RowsAffected()
    result.ResolvedRecords = rowsAffected
    
    // Handle unresolved records
    if rel.NotFoundHandling == NotFoundQuarantine {
        quarantined, err := r.quarantineUnresolvedFKs(ctx, rel, batchID)
        if err != nil {
            return nil, err
        }
        result.QuarantinedRecords = quarantined
    }
    
    return result, nil
}

func (r *fkResolver) resolveCompositeToSimpleFK(ctx context.Context, rel *FKRelationship, batchID uuid.UUID) (*FKResolutionResult, error) {
    result := &FKResolutionResult{
        RelationshipName: rel.Name,
    }
    
    // Build composite key JSON for lookup
    // Source columns: region_code, branch_code
    // Target column: branch_id
    
    var compositeKeyExpr string
    for i, col := range rel.SourceColumns {
        if i > 0 {
            compositeKeyExpr += " + ',' + "
        }
        compositeKeyExpr += fmt.Sprintf(`'"%s":"' + ISNULL(CAST(%s AS VARCHAR(200)), '') + '"'`, col.Name, col.Name)
    }
    compositeKeyExpr = "'{' + " + compositeKeyExpr + " + '}'"
    
    targetCol := rel.TargetColumns[0].Name
    
    updateQuery := fmt.Sprintf(`
        WITH CompositeSources AS (
            SELECT 
                PrimaryKey,
                %s AS CompositeKey
            FROM target.%s
            WHERE BatchID = @batchID
        ),
        Mappings AS (
            SELECT SourceKeyValue, TargetKeyValue
            FROM keymapping.KeyMappings
            WHERE EntityName = @parentEntity
              AND SourceKeyType = 'COMPOSITE'
        )
        UPDATE t
        SET t.%s = m.TargetKeyValue
        FROM target.%s t
        INNER JOIN CompositeSources cs ON t.PrimaryKey = cs.PrimaryKey
        INNER JOIN Mappings m ON cs.CompositeKey = m.SourceKeyValue
        WHERE t.BatchID = @batchID
    `,
        compositeKeyExpr, rel.ChildEntity,
        targetCol, rel.ChildEntity,
    )
    
    res, err := r.targetDB.ExecContext(ctx, updateQuery,
        sql.Named("batchID", batchID),
        sql.Named("parentEntity", rel.ParentEntity),
    )
    if err != nil {
        return nil, fmt.Errorf("updating composite FKs: %w", err)
    }
    
    rowsAffected, _ := res.RowsAffected()
    result.ResolvedRecords = rowsAffected
    
    return result, nil
}

func (r *fkResolver) resolveSelfReferentialFK(ctx context.Context, rel *FKRelationship, batchID uuid.UUID) (*FKResolutionResult, error) {
    // Self-referential requires special handling:
    // 1. Build mapping from source PK → target PK (already in registry)
    // 2. Update FK column using same mapping
    
    result := &FKResolutionResult{
        RelationshipName: rel.Name,
    }
    
    fkCol := rel.SourceColumns[0].Name
    targetFKCol := rel.TargetColumns[0].Name
    
    updateQuery := fmt.Sprintf(`
        UPDATE t
        SET t.%s = km.TargetKeyValue
        FROM target.%s t
        INNER JOIN keymapping.KeyMappings km 
            ON km.EntityName = @entityName
            AND km.SourceKeyValue = t.%s
        WHERE t.BatchID = @batchID
          AND t.%s IS NOT NULL
    `,
        targetFKCol, rel.ChildEntity, fkCol, fkCol,
    )
    
    res, err := r.targetDB.ExecContext(ctx, updateQuery,
        sql.Named("batchID", batchID),
        sql.Named("entityName", rel.ParentEntity), // Same as child for self-ref
    )
    if err != nil {
        return nil, err
    }
    
    rowsAffected, _ := res.RowsAffected()
    result.ResolvedRecords = rowsAffected
    
    return result, nil
}

func (r *fkResolver) resolveCompositeToCompositeFK(ctx context.Context, rel *FKRelationship, batchID uuid.UUID) (*FKResolutionResult, error) {
    // Both source and target have multiple columns
    // Need to parse JSON mapping and update each target column
    
    result := &FKResolutionResult{
        RelationshipName: rel.Name,
    }
    
    // This requires a more complex approach - potentially a temp table
    // or JSON parsing in SQL
    
    // Implementation depends on specific DB capabilities
    // For SQL Server, we can use JSON_VALUE
    
    return result, nil
}

func (r *fkResolver) quarantineUnresolvedFKs(ctx context.Context, rel *FKRelationship, batchID uuid.UUID) (int64, error) {
    sourceCol := rel.SourceColumns[0].Name
    
    // Find records where FK was not resolved
    query := fmt.Sprintf(`
        SELECT t.PrimaryKey, t.%s, t.RawData
        FROM target.%s t
        LEFT JOIN keymapping.KeyMappings km 
            ON km.EntityName = @parentEntity
            AND km.SourceKeyValue = t.%s
        WHERE t.BatchID = @batchID
          AND t.%s IS NOT NULL
          AND km.MappingID IS NULL
    `, sourceCol, rel.ChildEntity, sourceCol, sourceCol)
    
    rows, err := r.targetDB.QueryContext(ctx, query,
        sql.Named("batchID", batchID),
        sql.Named("parentEntity", rel.ParentEntity),
    )
    if err != nil {
        return 0, err
    }
    defer rows.Close()
    
    var count int64
    for rows.Next() {
        var pk, fkValue, rawData string
        if err := rows.Scan(&pk, &fkValue, &rawData); err != nil {
            continue
        }
        
        // Quarantine with specific error
        err := r.quarantine.Quarantine(ctx, &Record{
            SourceID: pk,
            RawData:  []byte(rawData),
        }, []ValidationError{{
            Field:    sourceCol,
            Rule:     "fk_resolution",
            Message:  fmt.Sprintf("Foreign key '%s' not found in %s key mappings", fkValue, rel.ParentEntity),
            Severity: SeverityError,
            Suggestion: fmt.Sprintf("Verify %s record with source key '%s' was migrated", rel.ParentEntity, fkValue),
        }})
        
        if err == nil {
            count++
        }
    }
    
    return count, nil
}
```

### Component 5: Processing Pipeline Integration

```yaml
# Updated entity configuration with FK relationships
# configs/entities.yaml (excerpt)

entities:
  - name: transactions
    tier: 1
    # ... existing config ...
    
    # FK relationships to resolve post-load
    foreign_keys:
      - name: fk_account
        type: SIMPLE
        source_column: account_id
        target_column: account_id
        parent_entity: accounts
        resolution_strategy: REGISTRY_LOOKUP
        not_found_handling: QUARANTINE
        
      - name: fk_customer
        type: SIMPLE
        source_column: customer_id
        target_column: customer_id
        parent_entity: customers
        resolution_strategy: REGISTRY_LOOKUP
        not_found_handling: QUARANTINE
        
  - name: employees
    tier: 3
    # ... existing config ...
    
    foreign_keys:
      - name: fk_branch
        type: COMPOSITE_TO_SIMPLE
        source_columns:
          - region_code
          - branch_code
        target_column: branch_id
        parent_entity: branches
        resolution_strategy: COMPOSITE_REGISTRY_LOOKUP
        not_found_handling: QUARANTINE
        
      - name: fk_manager
        type: SELF_REFERENTIAL
        source_column: manager_id
        target_column: manager_id
        parent_entity: employees
        resolution_strategy: REGISTRY_LOOKUP
        not_found_handling: SET_NULL
```

### Execution Flow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    COMPLETE MIGRATION FLOW WITH FK RESOLUTION                │
└─────────────────────────────────────────────────────────────────────────────┘

PHASE 1: REFERENCE DATA (Tier 3 - No Dependencies)
══════════════════════════════════════════════════
   ┌─────────────────────────────────────────────────────────────────────────┐
   │  1a. Extract branches    → 1b. Transform (register key mappings)        │
   │      regions, currencies     → 1c. Load to target                       │
   │                                                                          │
   │  Key Mappings Created:                                                   │
   │  ┌────────────────────────────────────────────────────────────────────┐ │
   │  │ EntityName │ SourceKeyValue                  │ TargetKeyValue       │ │
   │  │ branches   │ {"region":"WEST","code":"001"} │ b1c2d3e4-...         │ │
   │  │ branches   │ {"region":"EAST","code":"002"} │ e5f6g7h8-...         │ │
   │  │ regions    │ WEST                            │ r1s2t3u4-...         │ │
   │  └────────────────────────────────────────────────────────────────────┘ │
   └─────────────────────────────────────────────────────────────────────────┘

PHASE 2: CORE ENTITIES (Tier 2/3 - With Dependencies)
═════════════════════════════════════════════════════
   ┌─────────────────────────────────────────────────────────────────────────┐
   │  2a. Extract customers   → 2b. Transform (register key mappings)        │
   │      accounts, employees     → 2c. Load to target (with source FKs)     │
   │                              → 2d. RESOLVE FKs using registry           │
   │                                                                          │
   │  After 2d - FK Resolution:                                               │
   │  employees.branch_id: NULL → b1c2d3e4-... (resolved from composite)     │
   │  employees.manager_id: EMP-001 → e9f0a1b2-... (resolved self-ref)       │
   └─────────────────────────────────────────────────────────────────────────┘

PHASE 3: TRANSACTIONAL DATA (Tier 1 - High Volume)
══════════════════════════════════════════════════
   ┌─────────────────────────────────────────────────────────────────────────┐
   │  3a. Extract transactions → 3b. Transform (register key mappings)       │
   │      (chunked parallel)      → 3c. Load to target (with source FKs)    │
   │                               → 3d. RESOLVE FKs (batched, efficient)    │
   │                                                                          │
   │  FK Resolution Stats:                                                    │
   │  ┌────────────────────────────────────────────────────────────────────┐ │
   │  │ Relationship          │ Total     │ Resolved  │ Quarantined        │ │
   │  │ transactions→accounts │ 300M      │ 299.9M    │ 100K               │ │
   │  │ transactions→customers│ 300M      │ 299.95M   │ 50K                │ │
   │  └────────────────────────────────────────────────────────────────────┘ │
   └─────────────────────────────────────────────────────────────────────────┘
```

---

## Consequences

### Positive

| Benefit | Description |
|---------|-------------|
| **Complete Key Tracking** | Every source→target key transformation is recorded and auditable |
| **Flexible FK Types** | Supports simple, composite, and self-referential FK patterns |
| **High Performance** | Batch updates with cached lookups minimize DB round-trips |
| **Graceful Degradation** | Unresolved FKs are quarantined, not lost |
| **Idempotent** | FK resolution can be re-run safely after failures |
| **Configurable** | YAML-based relationship definitions, no code changes needed |

### Negative

| Challenge | Description |
|-----------|-------------|
| **Storage Overhead** | Key mapping table may grow large (300M+ rows for Tier 1) |
| **Memory Pressure** | Lookup cache requires memory proportional to unique keys |
| **Complexity** | Additional processing phase and configuration |
| **Ordering Dependency** | Parent entities must complete before child FK resolution |

### Mitigations

| Risk | Mitigation |
|------|------------|
| Storage overhead | Partition key mapping table by entity; archive after migration |
| Memory pressure | Segment cache by batch; use streaming for Tier 1 |
| Complexity | Clear documentation; automated validation of FK config |
| Ordering | Dependency graph ensures correct execution order |

---

## Performance Considerations

### Tier 1 (300M+ rows)

```
Strategy: Segmented batch updates with partitioned cache loading

1. Partition key mapping cache into segments (e.g., by first character)
2. Process child table in matching segments
3. Use set-based SQL UPDATE with JOIN to key mapping table
4. Target: 50K-100K FK updates per second

Example SQL for batched update:
┌────────────────────────────────────────────────────────────────────────────┐
│  UPDATE t                                                                  │
│  SET t.account_id = km.TargetKeyValue                                      │
│  FROM target.Transactions t WITH (TABLOCK)                                 │
│  INNER JOIN keymapping.KeyMappings km                                      │
│      ON km.EntityName = 'accounts'                                         │
│      AND km.SourceKeyValue = t.account_id                                  │
│  WHERE t.BatchID = @batchID                                                │
│      AND t.account_id LIKE @segment + '%'  -- Segment filter               │
└────────────────────────────────────────────────────────────────────────────┘
```

### Index Strategy

```sql
-- Key mapping table indexes for FK resolution
CREATE INDEX IX_KeyMapping_Lookup 
ON keymapping.KeyMappings (EntityName, SourceKeyValue) 
INCLUDE (TargetKeyValue)
WITH (DATA_COMPRESSION = PAGE);

-- Composite key lookup (for JSON-based composite keys)
CREATE INDEX IX_KeyMapping_Composite
ON keymapping.KeyMappings (EntityName, SourceKeyType)
INCLUDE (SourceKeyValue, TargetKeyValue)
WHERE SourceKeyType = 'COMPOSITE';

-- Target table index for FK update
CREATE INDEX IX_Target_BatchFK
ON target.Transactions (BatchID, account_id)
INCLUDE (PrimaryKey);
```

---

## Airflow Integration

```python
# deployments/airflow/dags/fk_resolution_tasks.py

def create_fk_resolution_tasks(dag, entity):
    """Create FK resolution tasks for an entity."""
    
    entity_name = entity['name']
    fk_relationships = entity.get('foreign_keys', [])
    
    if not fk_relationships:
        return None
    
    # FK Resolution task runs after Load
    resolve_fks = BashOperator(
        task_id=f'resolve_fks_{entity_name}',
        bash_command=f"""
            {MIGRATOR_BIN} resolve-fks \\
                --entity={entity_name} \\
                --batch-size=50000 \\
                --parallel-relationships
        """,
        pool='fk_resolution_pool',
        execution_timeout=timedelta(hours=2),
        dag=dag,
    )
    
    # Verification task
    verify_fks = BashOperator(
        task_id=f'verify_fks_{entity_name}',
        bash_command=f"""
            {MIGRATOR_BIN} verify-fks \\
                --entity={entity_name} \\
                --fail-on-orphan
        """,
        dag=dag,
    )
    
    resolve_fks >> verify_fks
    
    return resolve_fks
```

Updated DAG flow:

```
extract → validate → transform → load → resolve_fks → verify_fks → cleanup
                                              │
                                              ▼
                                    (quarantine unresolved)
```

---

## Alternatives Considered

### 1. Store Source Keys in Target Table

**Approach**: Add a `_source_key` column to every target table to preserve original values.

**Rejected because**:
- Adds permanent columns to target schema
- Increases storage overhead
- Target schema deviation from design

### 2. Pre-compute FK Values During Transform

**Approach**: Resolve FK values during transformation phase before load.

**Rejected because**:
- Requires parent records to be fully loaded first (circular dependency)
- Increases transform complexity and memory usage
- Harder to parallelize transform phase

### 3. Use Database-Level FK Deferral

**Approach**: Use database deferred FK constraints to allow temporary inconsistency.

**Rejected because**:
- Not all databases support deferred constraints equally
- Doesn't solve the key value mapping problem
- Risk of permanent orphan records

### 4. Two-Pass Load (Skeleton + FK Update)

**Approach**: First load all records without FKs, then update FKs in second pass.

**This is essentially what we chose**, refined with the key mapping registry pattern for tracking and efficiency.

---

## Implementation Checklist

- [ ] Create `keymapping` schema and tables
- [ ] Implement `KeyMappingRegistry` interface and SQL implementation
- [ ] Update `Transformer` to register key mappings during transform
- [ ] Implement `FKResolver` with all relationship type handlers
- [ ] Add FK relationship configuration to entity YAML schema
- [ ] Create `resolve-fks` CLI command
- [ ] Add FK resolution tasks to DAG factory
- [ ] Implement FK verification command
- [ ] Create monitoring dashboards for FK resolution metrics
- [ ] Write integration tests for each FK type scenario

---

## References

- [ADR-001: Quarantine and Correct Pattern](ADR-001-quarantine-and-correct-pattern.md)
- [ADR-003: Validation Rule Engine](ADR-003-validation-rule-engine.md)
- [Entity Configuration Guide](../design/05-ENTITY-CONFIGURATION.md)
- [Microsoft SQL Server - MERGE Statement](https://docs.microsoft.com/en-us/sql/t-sql/statements/merge-transact-sql)
- [Data Migration Patterns - Fowler](https://martinfowler.com/articles/data-migration.html)
