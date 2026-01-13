# ADR-007: Relationship and Surrogate Key Migration Strategy

## Status

**Proposed**

## Context

When migrating hundreds of tables with 300M+ records, table relationships present significant challenges:

1. **Surrogate Key Problem**: Legacy surrogate keys (auto-increment IDs, GUIDs) cannot be preserved if the target system generates new keys
2. **Relationship Dependency**: Child records reference parent records via foreign keys that must be updated
3. **Scale Challenge**: 300M+ records with multiple FK relationships require efficient bulk resolution
4. **Order Dependency**: Parent tables must be loaded before child tables for FK integrity

### Example Scenario

```
LEGACY DATABASE                         TARGET DATABASE
┌─────────────────────────┐            ┌─────────────────────────┐
│ customers               │            │ customers               │
│ ├─ customer_id: 1001    │  ────────► │ ├─ customer_id: UUID-A  │
│ └─ name: "John"         │            │ └─ name: "John"         │
├─────────────────────────┤            ├─────────────────────────┤
│ accounts                │            │ accounts                │
│ ├─ account_id: 5001     │  ────────► │ ├─ account_id: UUID-X   │
│ └─ customer_id: 1001 ◄──┼────?───────┼─└─ customer_id: UUID-A  │
├─────────────────────────┤            ├─────────────────────────┤
│ transactions (300M)     │            │ transactions            │
│ ├─ txn_id: 1            │  ────────► │ ├─ txn_id: UUID-T1      │
│ ├─ account_id: 5001 ◄───┼────?───────┼─├─ account_id: UUID-X   │
│ └─ customer_id: 1001 ◄──┼────?───────┼─└─ customer_id: UUID-A  │
└─────────────────────────┘            └─────────────────────────┘

CHALLENGE: How to efficiently resolve 300M+ FK references?
```

## Decision

We will implement a **Multi-Strategy Approach** based on relationship type and volume:

### Strategy Overview

| Strategy | Use Case | Performance | Complexity |
|----------|----------|-------------|------------|
| **1. Key Mapping Tables** | All surrogate keys | High (bulk ops) | Medium |
| **2. Phased Loading** | Dependency ordering | Required | Low |
| **3. Batch FK Resolution** | High-volume children | High (parallel) | Medium |
| **4. Natural Key Bridge** | When natural keys exist | Highest | Low |
| **5. Deferred Constraints** | All relationships | Enables parallelism | Low |

---

## Strategy 1: Key Mapping Tables

### Concept

Maintain a mapping table for each entity that stores legacy-to-new key relationships.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         KEY MAPPING ARCHITECTURE                                 │
└─────────────────────────────────────────────────────────────────────────────────┘

                          MAPPING TABLES
                         ┌──────────────────────────────────────┐
                         │  mapping.customers                   │
                         │  ┌────────────┬────────────────────┐ │
                         │  │ legacy_id  │ target_id          │ │
                         │  ├────────────┼────────────────────┤ │
                         │  │ 1001       │ UUID-A             │ │
                         │  │ 1002       │ UUID-B             │ │
                         │  └────────────┴────────────────────┘ │
                         ├──────────────────────────────────────┤
                         │  mapping.accounts                    │
                         │  ┌────────────┬────────────────────┐ │
                         │  │ legacy_id  │ target_id          │ │
                         │  ├────────────┼────────────────────┤ │
                         │  │ 5001       │ UUID-X             │ │
                         │  │ 5002       │ UUID-Y             │ │
                         │  └────────────┴────────────────────┘ │
                         └──────────────────────────────────────┘
```

### Schema Definition

```sql
-- Mapping schema for key translation
CREATE SCHEMA mapping;
GO

-- Template for entity mapping tables
-- One table per entity with surrogate keys
CREATE TABLE mapping.Customers (
    LegacyID VARCHAR(100) NOT NULL,
    TargetID UNIQUEIDENTIFIER NOT NULL,
    MigratedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    
    CONSTRAINT PK_Mapping_Customers PRIMARY KEY CLUSTERED (LegacyID),
    INDEX IX_Mapping_Customers_Target (TargetID)
) WITH (DATA_COMPRESSION = PAGE);

CREATE TABLE mapping.Accounts (
    LegacyID VARCHAR(100) NOT NULL,
    TargetID UNIQUEIDENTIFIER NOT NULL,
    MigratedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    
    CONSTRAINT PK_Mapping_Accounts PRIMARY KEY CLUSTERED (LegacyID),
    INDEX IX_Mapping_Accounts_Target (TargetID)
) WITH (DATA_COMPRESSION = PAGE);

-- For high-volume tables, partition by legacy ID hash
CREATE TABLE mapping.Transactions (
    LegacyID VARCHAR(100) NOT NULL,
    TargetID UNIQUEIDENTIFIER NOT NULL,
    MigratedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    PartitionKey AS (ABS(CHECKSUM(LegacyID)) % 100) PERSISTED,
    
    CONSTRAINT PK_Mapping_Transactions PRIMARY KEY CLUSTERED (PartitionKey, LegacyID)
) ON ps_MappingPartition(PartitionKey);
```

### Go Implementation

```go
// internal/migration/key_mapper.go

package migration

import (
    "context"
    "database/sql"
    "sync"
    
    "github.com/google/uuid"
)

// KeyMapper manages legacy-to-target key mappings
type KeyMapper struct {
    db           *sql.DB
    cache        sync.Map // In-memory cache for hot mappings
    entityConfig EntityConfig
}

// MappingEntry represents a key mapping
type MappingEntry struct {
    LegacyID string
    TargetID uuid.UUID
    BatchID  uuid.UUID
}

// RegisterMapping stores a new legacy-to-target key mapping
func (m *KeyMapper) RegisterMapping(ctx context.Context, entry MappingEntry) error {
    query := `
        INSERT INTO mapping.%s (LegacyID, TargetID, BatchID)
        VALUES (@legacyID, @targetID, @batchID)
    `
    _, err := m.db.ExecContext(ctx, 
        fmt.Sprintf(query, m.entityConfig.Name),
        sql.Named("legacyID", entry.LegacyID),
        sql.Named("targetID", entry.TargetID),
        sql.Named("batchID", entry.BatchID),
    )
    
    if err == nil {
        // Cache for fast lookup
        m.cache.Store(entry.LegacyID, entry.TargetID)
    }
    
    return err
}

// BulkRegisterMappings efficiently inserts multiple mappings
func (m *KeyMapper) BulkRegisterMappings(ctx context.Context, entries []MappingEntry) error {
    if len(entries) == 0 {
        return nil
    }
    
    // Use table-valued parameter or bulk insert
    query := fmt.Sprintf(`
        INSERT INTO mapping.%s (LegacyID, TargetID, BatchID)
        SELECT LegacyID, TargetID, BatchID FROM @mappings
    `, m.entityConfig.Name)
    
    tvp := createMappingTVP(entries)
    _, err := m.db.ExecContext(ctx, query, tvp)
    
    // Update cache
    for _, e := range entries {
        m.cache.Store(e.LegacyID, e.TargetID)
    }
    
    return err
}

// LookupTargetID resolves a legacy ID to target ID
func (m *KeyMapper) LookupTargetID(ctx context.Context, legacyID string) (uuid.UUID, error) {
    // Check cache first
    if cached, ok := m.cache.Load(legacyID); ok {
        return cached.(uuid.UUID), nil
    }
    
    // Query database
    var targetID uuid.UUID
    query := fmt.Sprintf(`
        SELECT TargetID FROM mapping.%s WHERE LegacyID = @legacyID
    `, m.entityConfig.Name)
    
    err := m.db.QueryRowContext(ctx, query, 
        sql.Named("legacyID", legacyID),
    ).Scan(&targetID)
    
    if err == nil {
        m.cache.Store(legacyID, targetID)
    }
    
    return targetID, err
}

// BulkLookupTargetIDs efficiently resolves multiple legacy IDs
func (m *KeyMapper) BulkLookupTargetIDs(ctx context.Context, legacyIDs []string) (map[string]uuid.UUID, error) {
    result := make(map[string]uuid.UUID, len(legacyIDs))
    missing := make([]string, 0)
    
    // Check cache first
    for _, id := range legacyIDs {
        if cached, ok := m.cache.Load(id); ok {
            result[id] = cached.(uuid.UUID)
        } else {
            missing = append(missing, id)
        }
    }
    
    if len(missing) == 0 {
        return result, nil
    }
    
    // Query missing from database
    query := fmt.Sprintf(`
        SELECT LegacyID, TargetID 
        FROM mapping.%s 
        WHERE LegacyID IN (SELECT value FROM STRING_SPLIT(@ids, ','))
    `, m.entityConfig.Name)
    
    rows, err := m.db.QueryContext(ctx, query, 
        sql.Named("ids", strings.Join(missing, ",")),
    )
    if err != nil {
        return nil, err
    }
    defer rows.Close()
    
    for rows.Next() {
        var legacyID string
        var targetID uuid.UUID
        rows.Scan(&legacyID, &targetID)
        result[legacyID] = targetID
        m.cache.Store(legacyID, targetID)
    }
    
    return result, nil
}

// PreloadCache loads frequently-used mappings into memory
func (m *KeyMapper) PreloadCache(ctx context.Context, entityName string, limit int) error {
    query := fmt.Sprintf(`
        SELECT TOP (@limit) LegacyID, TargetID 
        FROM mapping.%s 
        ORDER BY MigratedAt DESC
    `, entityName)
    
    rows, err := m.db.QueryContext(ctx, query, sql.Named("limit", limit))
    if err != nil {
        return err
    }
    defer rows.Close()
    
    for rows.Next() {
        var legacyID string
        var targetID uuid.UUID
        rows.Scan(&legacyID, &targetID)
        m.cache.Store(legacyID, targetID)
    }
    
    return nil
}
```

---

## Strategy 2: Phased Loading (Dependency Order)

### Concept

Load entities in topological order based on FK dependencies.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                    DEPENDENCY-ORDERED MIGRATION PHASES                           │
└─────────────────────────────────────────────────────────────────────────────────┘

   PHASE 1: Root Entities (No FK Dependencies)
   ┌─────────────────────────────────────────────────────────────────────────────┐
   │  branches ─────┐                                                            │
   │  currencies ───┼─► Load first, build mappings                               │
   │  regions ──────┘                                                            │
   └─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   PHASE 2: First-Level Dependents
   ┌─────────────────────────────────────────────────────────────────────────────┐
   │  customers (FK: branch_id, region_id) ───┐                                  │
   │  products (FK: category_id) ─────────────┼─► Resolve FKs from Phase 1 maps  │
   │  employees (FK: branch_id) ──────────────┘                                  │
   └─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   PHASE 3: Second-Level Dependents
   ┌─────────────────────────────────────────────────────────────────────────────┐
   │  accounts (FK: customer_id, branch_id) ──► Resolve from Phase 1+2 maps     │
   │  orders (FK: customer_id, product_id) ───►                                  │
   └─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   PHASE 4: High-Volume Tables
   ┌─────────────────────────────────────────────────────────────────────────────┐
   │  transactions (300M) (FK: account_id, customer_id)                          │
   │  transaction_details (800M) (FK: transaction_id)                            │
   │  audit_logs (500M)                                                          │
   │                                                                             │
   │  ► Parallel chunk processing with batch FK resolution                       │
   └─────────────────────────────────────────────────────────────────────────────┘
```

### Configuration

```yaml
# configs/relationships.yaml

version: "1.0"

# Define entity dependencies for migration ordering
dependencies:
  # Tier 3: Root entities (no dependencies)
  branches:
    dependencies: []
    
  regions:
    dependencies: []
    
  currencies:
    dependencies: []
    
  status_codes:
    dependencies: []
    
  account_types:
    dependencies: []
    
  customer_types:
    dependencies: []
    
  product_categories:
    dependencies: []

  # Tier 3: First-level dependents
  products:
    dependencies:
      - product_categories
    foreign_keys:
      - field: category_id
        references: product_categories.category_id
        
  # Tier 2: Core entities
  customers:
    dependencies:
      - branches
      - regions
      - customer_types
    foreign_keys:
      - field: branch_id
        references: branches.branch_code
      - field: region_id
        references: regions.region_id
      - field: customer_type
        references: customer_types.type_code
        
  accounts:
    dependencies:
      - customers
      - branches
      - account_types
    foreign_keys:
      - field: customer_id
        references: customers.customer_id
      - field: branch_id
        references: branches.branch_code
      - field: account_type
        references: account_types.type_code
        
  # Tier 1: High-volume tables
  transactions:
    dependencies:
      - accounts
      - customers
    foreign_keys:
      - field: account_id
        references: accounts.account_id
      - field: customer_id
        references: customers.customer_id
        
  transaction_details:
    dependencies:
      - transactions
    foreign_keys:
      - field: transaction_id
        references: transactions.transaction_id

# Migration phases (generated from dependency graph)
phases:
  - name: phase_1_root
    entities: [branches, regions, currencies, status_codes, account_types, customer_types, product_categories]
    parallel: true
    
  - name: phase_2_products
    entities: [products]
    parallel: false
    
  - name: phase_3_customers
    entities: [customers]
    parallel: false
    
  - name: phase_4_accounts
    entities: [accounts, orders, payments]
    parallel: true
    
  - name: phase_5_high_volume
    entities: [transactions, transaction_details, audit_logs]
    parallel: false  # Sequential for FK resolution
```

### Dependency Resolver

```go
// internal/migration/dependency_resolver.go

package migration

import (
    "fmt"
    "sort"
)

type DependencyGraph struct {
    entities map[string]*EntityDependency
}

type EntityDependency struct {
    Name         string
    Dependencies []string
    ForeignKeys  []ForeignKeyDef
    Phase        int
}

type ForeignKeyDef struct {
    Field      string
    References string // format: "table.field"
}

// ResolvePhases performs topological sort to determine migration order
func (g *DependencyGraph) ResolvePhases() ([][]string, error) {
    // Calculate in-degrees
    inDegree := make(map[string]int)
    for name := range g.entities {
        inDegree[name] = 0
    }
    
    for _, entity := range g.entities {
        for _, dep := range entity.Dependencies {
            inDegree[entity.Name]++
        }
    }
    
    // Kahn's algorithm for topological sort
    var phases [][]string
    remaining := len(g.entities)
    
    for remaining > 0 {
        // Find all entities with in-degree 0
        var currentPhase []string
        for name, degree := range inDegree {
            if degree == 0 {
                currentPhase = append(currentPhase, name)
            }
        }
        
        if len(currentPhase) == 0 && remaining > 0 {
            return nil, fmt.Errorf("circular dependency detected")
        }
        
        // Sort for deterministic order
        sort.Strings(currentPhase)
        phases = append(phases, currentPhase)
        
        // Remove processed entities
        for _, name := range currentPhase {
            delete(inDegree, name)
            remaining--
            
            // Reduce in-degree of dependents
            for _, entity := range g.entities {
                for _, dep := range entity.Dependencies {
                    if dep == name {
                        inDegree[entity.Name]--
                    }
                }
            }
        }
    }
    
    return phases, nil
}
```

---

## Strategy 3: Batch FK Resolution

### Concept

For high-volume tables (300M+ rows), resolve foreign keys in parallel batches.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                    BATCH FK RESOLUTION (Tier 1 Tables)                          │
└─────────────────────────────────────────────────────────────────────────────────┘

   STAGING TABLE (300M rows)                    MAPPING TABLES
   ┌─────────────────────────────────┐         ┌──────────────────────────┐
   │ staging.Transactions            │         │ mapping.Accounts (15M)   │
   │ ┌────────┬─────────┬──────────┐│         │ mapping.Customers (8M)   │
   │ │ TXN_ID │ ACCT_ID │ CUST_ID  ││         └──────────────────────────┘
   │ ├────────┼─────────┼──────────┤│
   │ │ 1      │ 5001    │ 1001     ││
   │ │ 2      │ 5002    │ 1002     ││
   │ │ ...    │ ...     │ ...      ││
   │ │ 300M   │ 5999    │ 1999     ││
   │ └────────┴─────────┴──────────┘│
   └─────────────────────────────────┘
                     │
                     ▼
   PARALLEL BATCH RESOLUTION (10 workers)
   ┌─────────────────────────────────────────────────────────────────────────────┐
   │  Worker 1: Rows 1-30M      ────► Batch lookup: account_ids, customer_ids   │
   │  Worker 2: Rows 30M-60M    ────► Batch lookup: account_ids, customer_ids   │
   │  Worker 3: Rows 60M-90M    ────► Batch lookup: account_ids, customer_ids   │
   │  ...                                                                        │
   │  Worker 10: Rows 270M-300M ────► Batch lookup: account_ids, customer_ids   │
   └─────────────────────────────────────────────────────────────────────────────┘
                     │
                     ▼
   TARGET TABLE (with resolved FKs)
   ┌─────────────────────────────────┐
   │ target.Transactions             │
   │ ┌──────────┬──────────┬───────┐│
   │ │ TXN_ID   │ ACCT_ID  │CUST_ID││
   │ ├──────────┼──────────┼───────┤│
   │ │ UUID-T1  │ UUID-X   │ UUID-A││
   │ │ UUID-T2  │ UUID-Y   │ UUID-B││
   │ └──────────┴──────────┴───────┘│
   └─────────────────────────────────┘
```

### High-Performance Implementation

```go
// internal/migration/batch_fk_resolver.go

package migration

import (
    "context"
    "sync"
    
    "github.com/google/uuid"
    "golang.org/x/sync/errgroup"
)

type BatchFKResolver struct {
    db          *sql.DB
    mappers     map[string]*KeyMapper // One per referenced entity
    config      EntityConfig
    batchSize   int
    parallelism int
}

type ResolvedRecord struct {
    StagingID     int64
    TransformedFK map[string]uuid.UUID // field -> resolved target ID
}

// ResolveAllForeignKeys processes all staging records in parallel batches
func (r *BatchFKResolver) ResolveAllForeignKeys(ctx context.Context, batchID uuid.UUID) error {
    // Get total count
    var totalRows int64
    err := r.db.QueryRowContext(ctx, `
        SELECT COUNT(*) FROM staging.Transactions WHERE BatchID = @batchID
    `, sql.Named("batchID", batchID)).Scan(&totalRows)
    if err != nil {
        return err
    }
    
    // Preload mapping caches for referenced entities
    for entityName, mapper := range r.mappers {
        if err := mapper.PreloadCache(ctx, entityName, 1000000); err != nil {
            return fmt.Errorf("failed to preload %s mappings: %w", entityName, err)
        }
    }
    
    // Process in parallel batches
    g, ctx := errgroup.WithContext(ctx)
    g.SetLimit(r.parallelism)
    
    numBatches := (totalRows + int64(r.batchSize) - 1) / int64(r.batchSize)
    
    for i := int64(0); i < numBatches; i++ {
        offset := i * int64(r.batchSize)
        g.Go(func() error {
            return r.processBatch(ctx, batchID, offset, r.batchSize)
        })
    }
    
    return g.Wait()
}

func (r *BatchFKResolver) processBatch(ctx context.Context, batchID uuid.UUID, offset int64, limit int) error {
    // Fetch batch of staging records
    query := `
        SELECT StagingID, RawData
        FROM staging.Transactions
        WHERE BatchID = @batchID
        ORDER BY StagingID
        OFFSET @offset ROWS FETCH NEXT @limit ROWS ONLY
    `
    
    rows, err := r.db.QueryContext(ctx, query,
        sql.Named("batchID", batchID),
        sql.Named("offset", offset),
        sql.Named("limit", limit),
    )
    if err != nil {
        return err
    }
    defer rows.Close()
    
    // Collect all FK values for batch lookup
    type recordFKs struct {
        stagingID int64
        fkValues  map[string]string // field -> legacy value
    }
    var records []recordFKs
    fkValuesPerEntity := make(map[string][]string) // entity -> legacy IDs
    
    for rows.Next() {
        var stagingID int64
        var rawData []byte
        rows.Scan(&stagingID, &rawData)
        
        // Decompress and parse JSON
        data, _ := decompress(rawData)
        var record map[string]interface{}
        json.Unmarshal(data, &record)
        
        rec := recordFKs{stagingID: stagingID, fkValues: make(map[string]string)}
        
        for _, fk := range r.config.ForeignKeys {
            if val, ok := record[fk.Field]; ok {
                legacyID := fmt.Sprintf("%v", val)
                rec.fkValues[fk.Field] = legacyID
                fkValuesPerEntity[fk.ReferencesTable] = append(
                    fkValuesPerEntity[fk.ReferencesTable], legacyID,
                )
            }
        }
        records = append(records, rec)
    }
    
    // Batch lookup all FK mappings
    resolvedMappings := make(map[string]map[string]uuid.UUID) // entity -> legacyID -> targetID
    
    for entityName, legacyIDs := range fkValuesPerEntity {
        mapper := r.mappers[entityName]
        mappings, err := mapper.BulkLookupTargetIDs(ctx, deduplicate(legacyIDs))
        if err != nil {
            return fmt.Errorf("failed to lookup %s mappings: %w", entityName, err)
        }
        resolvedMappings[entityName] = mappings
    }
    
    // Build resolved records
    var resolved []ResolvedRecord
    for _, rec := range records {
        res := ResolvedRecord{
            StagingID:     rec.stagingID,
            TransformedFK: make(map[string]uuid.UUID),
        }
        
        for _, fk := range r.config.ForeignKeys {
            if legacyID, ok := rec.fkValues[fk.Field]; ok {
                if mappings, ok := resolvedMappings[fk.ReferencesTable]; ok {
                    if targetID, ok := mappings[legacyID]; ok {
                        res.TransformedFK[fk.Field] = targetID
                    }
                }
            }
        }
        resolved = append(resolved, res)
    }
    
    // Bulk update staging or directly insert to target
    return r.bulkUpdateResolved(ctx, resolved)
}

func (r *BatchFKResolver) bulkUpdateResolved(ctx context.Context, resolved []ResolvedRecord) error {
    // Use table-valued parameter for efficient bulk update
    // Or insert directly to target with resolved FKs
    
    // Example: Direct insert to target
    for _, batch := range chunkSlice(resolved, 1000) {
        if err := r.insertToTarget(ctx, batch); err != nil {
            return err
        }
    }
    return nil
}

func deduplicate(slice []string) []string {
    seen := make(map[string]struct{})
    result := make([]string, 0, len(slice))
    for _, s := range slice {
        if _, ok := seen[s]; !ok {
            seen[s] = struct{}{}
            result = append(result, s)
        }
    }
    return result
}
```

---

## Strategy 4: Natural Key Bridge

### Concept

When natural/business keys exist, use them to resolve relationships without mapping tables.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         NATURAL KEY RESOLUTION                                   │
└─────────────────────────────────────────────────────────────────────────────────┘

   Instead of:
   ┌────────────────────────────────────────────────────────────────┐
   │  Legacy: account_id = 5001                                     │
   │    └──► Lookup mapping: 5001 → UUID-X                          │
   │        └──► Target: account_id = UUID-X                        │
   └────────────────────────────────────────────────────────────────┘

   Use natural key:
   ┌────────────────────────────────────────────────────────────────┐
   │  Legacy: account_number = "1234567890" (natural key)           │
   │    └──► Direct lookup in target by account_number              │
   │        └──► Target: found account with UUID-X                  │
   └────────────────────────────────────────────────────────────────┘

   Applicable when:
   ✓ Entity has immutable natural/business key
   ✓ Natural key exists in both legacy and target
   ✓ Target table already loaded with natural key
```

### Configuration

```yaml
# configs/entities.yaml (extended)

entities:
  - name: transactions
    tier: 1
    estimated_rows: 350000000
    dependencies:
      - accounts
      - customers
    
    # FK resolution strategy per relationship
    foreign_keys:
      - field: account_id
        references: 
          table: accounts
          field: account_id
        resolution_strategy: mapping  # Use key mapping table
        
      - field: customer_id
        references:
          table: customers
          field: customer_id
        resolution_strategy: natural_key
        natural_key:
          source_field: customer_ssn    # SSN in legacy
          target_field: tax_id          # Same value in target
```

### Natural Key Resolver

```go
// internal/migration/natural_key_resolver.go

type NaturalKeyResolver struct {
    db           *sql.DB
    naturalKeyFn func(record map[string]interface{}) string
    targetTable  string
    targetField  string
}

func (r *NaturalKeyResolver) ResolveByNaturalKey(ctx context.Context, naturalKeyValue string) (uuid.UUID, error) {
    var targetID uuid.UUID
    
    query := fmt.Sprintf(`
        SELECT %s FROM %s WHERE %s = @naturalKey
    `, r.targetField+"_id", r.targetTable, r.targetField)
    
    err := r.db.QueryRowContext(ctx, query,
        sql.Named("naturalKey", naturalKeyValue),
    ).Scan(&targetID)
    
    return targetID, err
}

// BulkResolveByNaturalKeys efficiently resolves multiple records
func (r *NaturalKeyResolver) BulkResolveByNaturalKeys(ctx context.Context, naturalKeys []string) (map[string]uuid.UUID, error) {
    result := make(map[string]uuid.UUID)
    
    query := fmt.Sprintf(`
        SELECT %s, %s_id 
        FROM %s 
        WHERE %s IN (SELECT value FROM STRING_SPLIT(@keys, ','))
    `, r.targetField, r.targetField[:len(r.targetField)-3], r.targetTable, r.targetField)
    
    rows, err := r.db.QueryContext(ctx, query,
        sql.Named("keys", strings.Join(naturalKeys, ",")),
    )
    if err != nil {
        return nil, err
    }
    defer rows.Close()
    
    for rows.Next() {
        var naturalKey string
        var targetID uuid.UUID
        rows.Scan(&naturalKey, &targetID)
        result[naturalKey] = targetID
    }
    
    return result, nil
}
```

---

## Strategy 5: Deferred Constraints

### Concept

Disable FK constraints during bulk loading, then validate and enable after all data is loaded.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                       DEFERRED CONSTRAINT STRATEGY                               │
└─────────────────────────────────────────────────────────────────────────────────┘

   PHASE 1: DISABLE CONSTRAINTS
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  ALTER TABLE transactions NOCHECK CONSTRAINT ALL;                          │
   │  ALTER TABLE transaction_details NOCHECK CONSTRAINT ALL;                   │
   │  -- Enables parallel loading without FK checks                             │
   └────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   PHASE 2: PARALLEL BULK LOAD (Maximum Performance)
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  Worker 1 ───► Load customers chunk 1                                      │
   │  Worker 2 ───► Load accounts chunk 1                                       │
   │  Worker 3 ───► Load transactions chunk 1                                   │
   │  ...          (No FK validation overhead)                                  │
   └────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   PHASE 3: FK RESOLUTION (Batch Update)
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  UPDATE t SET                                                              │
   │      account_id = m_acc.TargetID,                                          │
   │      customer_id = m_cust.TargetID                                         │
   │  FROM transactions t                                                       │
   │  JOIN mapping.Accounts m_acc ON t.legacy_account_id = m_acc.LegacyID       │
   │  JOIN mapping.Customers m_cust ON t.legacy_customer_id = m_cust.LegacyID   │
   └────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   PHASE 4: VALIDATE AND RE-ENABLE
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  -- Validate FK integrity                                                  │
   │  DBCC CHECKCONSTRAINTS('transactions');                                    │
   │                                                                            │
   │  -- Re-enable if valid                                                     │
   │  ALTER TABLE transactions WITH CHECK CHECK CONSTRAINT ALL;                 │
   └────────────────────────────────────────────────────────────────────────────┘
```

### SQL Implementation

```sql
-- Disable all FK constraints on target tables
CREATE PROCEDURE migration.DisableConstraints
    @TableNames NVARCHAR(MAX)  -- Comma-separated table names
AS
BEGIN
    DECLARE @SQL NVARCHAR(MAX) = '';
    
    SELECT @SQL = @SQL + 
        'ALTER TABLE ' + QUOTENAME(t.TABLE_SCHEMA) + '.' + QUOTENAME(t.TABLE_NAME) + 
        ' NOCHECK CONSTRAINT ALL;' + CHAR(13)
    FROM STRING_SPLIT(@TableNames, ',') s
    JOIN INFORMATION_SCHEMA.TABLES t ON t.TABLE_NAME = TRIM(s.value)
    WHERE t.TABLE_TYPE = 'BASE TABLE';
    
    EXEC sp_executesql @SQL;
END;
GO

-- Re-enable and validate constraints
CREATE PROCEDURE migration.EnableConstraints
    @TableNames NVARCHAR(MAX)
AS
BEGIN
    DECLARE @SQL NVARCHAR(MAX) = '';
    DECLARE @ValidationErrors TABLE (
        TableName NVARCHAR(256),
        ConstraintName NVARCHAR(256),
        WhereClause NVARCHAR(MAX)
    );
    
    -- Validate each table
    DECLARE @TableName NVARCHAR(256);
    DECLARE cur CURSOR FOR 
        SELECT TRIM(value) FROM STRING_SPLIT(@TableNames, ',');
    
    OPEN cur;
    FETCH NEXT FROM cur INTO @TableName;
    
    WHILE @@FETCH_STATUS = 0
    BEGIN
        BEGIN TRY
            DBCC CHECKCONSTRAINTS(@TableName) WITH ALL_CONSTRAINTS;
        END TRY
        BEGIN CATCH
            INSERT INTO @ValidationErrors VALUES (
                @TableName, 
                ERROR_MESSAGE(), 
                'DBCC CHECKCONSTRAINTS failed'
            );
        END CATCH
        
        FETCH NEXT FROM cur INTO @TableName;
    END;
    
    CLOSE cur;
    DEALLOCATE cur;
    
    -- Check for validation errors
    IF EXISTS (SELECT 1 FROM @ValidationErrors)
    BEGIN
        SELECT * FROM @ValidationErrors;
        RAISERROR('Constraint validation failed. See results for details.', 16, 1);
        RETURN;
    END
    
    -- Re-enable constraints
    SELECT @SQL = @SQL + 
        'ALTER TABLE ' + QUOTENAME(t.TABLE_SCHEMA) + '.' + QUOTENAME(t.TABLE_NAME) + 
        ' WITH CHECK CHECK CONSTRAINT ALL;' + CHAR(13)
    FROM STRING_SPLIT(@TableNames, ',') s
    JOIN INFORMATION_SCHEMA.TABLES t ON t.TABLE_NAME = TRIM(s.value)
    WHERE t.TABLE_TYPE = 'BASE TABLE';
    
    EXEC sp_executesql @SQL;
END;
GO

-- Batch FK resolution procedure
CREATE PROCEDURE migration.ResolveForeignKeys
    @EntityName VARCHAR(100),
    @BatchSize INT = 100000
AS
BEGIN
    SET NOCOUNT ON;
    
    DECLARE @SQL NVARCHAR(MAX);
    DECLARE @RowsAffected INT = 1;
    DECLARE @TotalResolved BIGINT = 0;
    
    -- Generate dynamic UPDATE based on entity config
    -- This is entity-specific; example for transactions:
    
    IF @EntityName = 'transactions'
    BEGIN
        WHILE @RowsAffected > 0
        BEGIN
            UPDATE TOP (@BatchSize) t
            SET 
                t.account_id = m_acc.TargetID,
                t.customer_id = m_cust.TargetID,
                t.fk_resolved = 1
            FROM target.Transactions t
            INNER JOIN mapping.Accounts m_acc ON t.legacy_account_id = m_acc.LegacyID
            INNER JOIN mapping.Customers m_cust ON t.legacy_customer_id = m_cust.LegacyID
            WHERE t.fk_resolved = 0;
            
            SET @RowsAffected = @@ROWCOUNT;
            SET @TotalResolved += @RowsAffected;
            
            -- Checkpoint progress
            PRINT CONCAT('Resolved ', @TotalResolved, ' records');
        END
    END
END;
GO
```

---

## Recommended Approach by Volume

### Decision Matrix

| Entity Type | Volume | Strategy Combination |
|------------|--------|---------------------|
| Reference (Tier 3) | <1M | Mapping Tables + Phased Loading |
| Core (Tier 2) | 1-100M | Mapping Tables + Phased Loading + Natural Keys (where available) |
| High-Volume (Tier 1) | >100M | Deferred Constraints + Batch FK Resolution + Partitioned Mappings |

### Performance Benchmarks

| Strategy | 1M Records | 100M Records | 300M Records |
|----------|------------|--------------|--------------|
| Row-by-row FK lookup | 2 hours | 200+ hours | N/A |
| Batch FK resolution (10K batch) | 5 min | 8 hours | 24 hours |
| Batch FK resolution (100K batch) | 3 min | 5 hours | 15 hours |
| Deferred + Bulk Update | 1 min | 2 hours | 6 hours |
| Natural Key (indexed) | 30 sec | 1 hour | 3 hours |

---

## Implementation Summary

### Migration Flow with FK Resolution

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                    COMPLETE MIGRATION FLOW WITH FK RESOLUTION                    │
└─────────────────────────────────────────────────────────────────────────────────┘

   1. PREPARATION
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  a. Analyze dependencies → Generate phase order                            │
   │  b. Create mapping tables for all entities                                 │
   │  c. Disable FK constraints on target (for Tier 1)                          │
   └────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   2. PHASE 1-3: LOAD REFERENCE + CORE (Tier 3, 2)
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  For each entity (in dependency order):                                    │
   │    a. Extract from legacy                                                  │
   │    b. Validate                                                             │
   │    c. Generate new target ID (or preserve if applicable)                   │
   │    d. Register mapping: legacy_id → target_id                              │
   │    e. Resolve FKs using parent mappings (from previous phases)             │
   │    f. Load to target                                                       │
   └────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   3. PHASE 4: LOAD HIGH-VOLUME (Tier 1)
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  For each high-volume entity:                                              │
   │    a. Extract in parallel chunks → staging                                 │
   │    b. Validate in streaming mode                                           │
   │    c. Generate new target IDs in bulk                                      │
   │    d. Bulk register mappings (partitioned)                                 │
   │    e. Parallel batch FK resolution using mapping cache                     │
   │    f. Bulk load to target (constraints disabled)                           │
   └────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
   4. FINALIZATION
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  a. Validate FK integrity (DBCC CHECKCONSTRAINTS)                          │
   │  b. Re-enable FK constraints                                               │
   │  c. Update statistics                                                      │
   │  d. Verify record counts match                                             │
   └────────────────────────────────────────────────────────────────────────────┘
```

## Consequences

### Positive

- **High Performance**: Batch operations achieve 10-100x speedup over row-by-row
- **Scalable**: Handles 300M+ records through parallel processing
- **Resumable**: Mapping tables enable restart from any point
- **Auditable**: Complete lineage from legacy to target IDs
- **Flexible**: Multiple strategies for different scenarios

### Negative

- **Storage Overhead**: Mapping tables add ~5-10% storage
- **Complexity**: Multiple strategies require careful orchestration
- **Memory**: Caching large mapping tables requires significant RAM

### Mitigations

| Risk | Mitigation |
|------|------------|
| Mapping table size | Partition by hash, archive after migration |
| Memory pressure | LRU cache with configurable size limit |
| Orphaned FKs | Validation phase catches all integrity issues |
| Performance degradation | Monitor and adjust batch sizes |

## References

- [ADR-005: High-Volume Scaling Architecture](ADR-005-high-volume-scaling-architecture.md)
- [ADR-006: Partition Task Strategy](ADR-006-partition-task-strategy.md)
- [High-Volume Architecture Design](../design/04-HIGH-VOLUME-ARCHITECTURE.md)
