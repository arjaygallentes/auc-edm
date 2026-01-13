# Foreign Key Resolution Patterns

## Overview

This document provides detailed patterns and implementation guidance for post-transformation foreign key resolution as defined in [ADR-007](../adr/ADR-007-post-transformation-key-mapping.md).

---

## Pattern 1: Simple Key Remapping

### Scenario

Source uses legacy format keys, target uses new format (UUIDs, sequences, etc.)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         SIMPLE KEY REMAPPING FLOW                            │
└─────────────────────────────────────────────────────────────────────────────┘

STEP 1: Parent Table Transform (accounts)
─────────────────────────────────────────
   Source Record                    Transform                    Target Record
┌─────────────────────┐         ┌───────────────┐         ┌─────────────────────┐
│ account_id: ACC-001 │   ──▶   │ Generate UUID │   ──▶   │ account_id: 550e84..│
│ name: "Checking"    │         │ Register Map  │         │ name: "Checking"    │
│ balance: 1000.00    │         └───────────────┘         │ balance: 1000.00    │
└─────────────────────┘                │                  └─────────────────────┘
                                       │
                                       ▼
                            ┌─────────────────────────┐
                            │ KEY MAPPING REGISTRY    │
                            │ ━━━━━━━━━━━━━━━━━━━━━━━ │
                            │ Entity: accounts        │
                            │ Source: ACC-001         │
                            │ Target: 550e84...       │
                            └─────────────────────────┘

STEP 2: Child Table Transform (transactions) - INITIAL LOAD
────────────────────────────────────────────────────────────
   Source Record                    Transform                    Target Record
┌─────────────────────┐         ┌───────────────┐         ┌─────────────────────┐
│ txn_id: TXN-001     │   ──▶   │ Generate UUID │   ──▶   │ txn_id: a1b2c3...   │
│ account_id: ACC-001 │         │ KEEP SOURCE FK│         │ account_id: ACC-001 │ ◄── Still has
│ amount: 100.00      │         │ (temporary)   │         │ amount: 100.00      │     source key!
└─────────────────────┘         └───────────────┘         └─────────────────────┘

STEP 3: FK Resolution (Post-Load)
─────────────────────────────────
                            ┌─────────────────────────┐
                            │ KEY MAPPING REGISTRY    │
                            │ ━━━━━━━━━━━━━━━━━━━━━━━ │
                            │ Source: ACC-001         │
                            │ Target: 550e84...       │───────────┐
                            └─────────────────────────┘           │
                                                                  │ LOOKUP
   Target (Before)                                               │
┌─────────────────────┐                                          │
│ txn_id: a1b2c3...   │         UPDATE SET                       │
│ account_id: ACC-001 │ ◄───────────────────────────────────────┘
│ amount: 100.00      │         account_id = 550e84...
└─────────────────────┘
          │
          ▼
   Target (After)
┌─────────────────────┐
│ txn_id: a1b2c3...   │
│ account_id: 550e84..│ ◄── Resolved!
│ amount: 100.00      │
└─────────────────────┘
```

### SQL Implementation

```sql
-- Step 1: During transform - register mapping
INSERT INTO keymapping.KeyMappings (EntityName, SourceKeyType, SourceKeyValue, TargetKeyValue, BatchID)
VALUES ('accounts', 'SIMPLE', 'ACC-001', '550e8400-e29b-41d4-a716-446655440000', @batchID);

-- Step 2: Load transactions with source FK values (unchanged)
INSERT INTO target.Transactions (txn_id, account_id, amount, BatchID)
VALUES ('a1b2c3d4-...', 'ACC-001', 100.00, @batchID);  -- Still using source FK

-- Step 3: Resolve FKs post-load
UPDATE t
SET t.account_id = km.TargetKeyValue
FROM target.Transactions t
INNER JOIN keymapping.KeyMappings km 
    ON km.EntityName = 'accounts'
    AND km.SourceKeyValue = t.account_id
WHERE t.BatchID = @batchID;
```

---

## Pattern 2: Multiple FK Columns to Same Parent

### Scenario

A table has multiple columns referencing the same parent table (e.g., transfers with from/to accounts).

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    MULTIPLE FK COLUMNS RESOLUTION                            │
└─────────────────────────────────────────────────────────────────────────────┘

Source: transfers table
┌──────────────────────────────────────────────────────────────────────────┐
│ transfer_id │ from_account_id │ to_account_id │ amount   │ date         │
├─────────────┼─────────────────┼───────────────┼──────────┼──────────────┤
│ XFER-001    │ ACC-001         │ ACC-002       │ 500.00   │ 2024-01-15   │
│ XFER-002    │ ACC-002         │ ACC-003       │ 250.00   │ 2024-01-16   │
└─────────────┴─────────────────┴───────────────┴──────────┴──────────────┘
                    │                   │
                    │                   │
                    ▼                   ▼
              ┌─────────────────────────────────────┐
              │       KEY MAPPING REGISTRY          │
              │ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ │
              │ accounts | ACC-001 | 550e8400-...  │
              │ accounts | ACC-002 | 661f9511-...  │
              │ accounts | ACC-003 | 772g0622-...  │
              └─────────────────────────────────────┘
                    │                   │
                    │                   │
                    ▼                   ▼
         FK Resolution #1        FK Resolution #2
         (from_account_id)       (to_account_id)
                    │                   │
                    ▼                   ▼

Target: transfers table (RESOLVED)
┌──────────────────────────────────────────────────────────────────────────┐
│ transfer_id │ from_account_id │ to_account_id │ amount   │ date         │
├─────────────┼─────────────────┼───────────────┼──────────┼──────────────┤
│ x1y2z3...   │ 550e8400-...    │ 661f9511-...  │ 500.00   │ 2024-01-15   │
│ x2y3z4...   │ 661f9511-...    │ 772g0622-...  │ 250.00   │ 2024-01-16   │
└─────────────┴─────────────────┴───────────────┴──────────┴──────────────┘
```

### Configuration

```yaml
# configs/key_mappings/relationships.yaml
relationships:
  - name: transfers_from_account
    child_entity: transfers
    parent_entity: accounts
    type: SIMPLE
    source:
      column: from_account_id
    target:
      column: from_account_id
    resolution:
      strategy: REGISTRY_LOOKUP
      
  - name: transfers_to_account
    child_entity: transfers
    parent_entity: accounts
    type: SIMPLE
    source:
      column: to_account_id
    target:
      column: to_account_id
    resolution:
      strategy: REGISTRY_LOOKUP
```

### SQL Implementation

```sql
-- Resolve from_account_id
UPDATE t
SET t.from_account_id = km.TargetKeyValue
FROM target.Transfers t
INNER JOIN keymapping.KeyMappings km 
    ON km.EntityName = 'accounts'
    AND km.SourceKeyValue = t.from_account_id
WHERE t.BatchID = @batchID;

-- Resolve to_account_id (separate pass)
UPDATE t
SET t.to_account_id = km.TargetKeyValue
FROM target.Transfers t
INNER JOIN keymapping.KeyMappings km 
    ON km.EntityName = 'accounts'
    AND km.SourceKeyValue = t.to_account_id
WHERE t.BatchID = @batchID;

-- Alternative: Single UPDATE with multiple JOINs
UPDATE t
SET t.from_account_id = km_from.TargetKeyValue,
    t.to_account_id = km_to.TargetKeyValue
FROM target.Transfers t
LEFT JOIN keymapping.KeyMappings km_from 
    ON km_from.EntityName = 'accounts'
    AND km_from.SourceKeyValue = t.from_account_id
LEFT JOIN keymapping.KeyMappings km_to
    ON km_to.EntityName = 'accounts'
    AND km_to.SourceKeyValue = t.to_account_id
WHERE t.BatchID = @batchID;
```

---

## Pattern 3: Composite Key to Single Key

### Scenario

Source uses a composite key (multiple columns), target uses a single generated key.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    COMPOSITE TO SINGLE KEY RESOLUTION                        │
└─────────────────────────────────────────────────────────────────────────────┘

Source: branches table (Composite PK)
┌────────────────────────────────────────────────────────┐
│ region_code │ branch_code │ name          │ address    │
├─────────────┼─────────────┼───────────────┼────────────┤
│ WEST        │ BR-001      │ San Francisco │ 123 Main   │
│ WEST        │ BR-002      │ Los Angeles   │ 456 Oak    │
│ EAST        │ BR-001      │ New York      │ 789 Park   │  ◄── Same branch_code
└─────────────┴─────────────┴───────────────┴────────────┘     different region!
       │             │
       └──────┬──────┘
              │
        Composite PK
              │
              ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         KEY MAPPING REGISTRY                                 │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ │
│ Entity   │ SourceKeyType │ SourceKeyValue                    │ TargetKey   │
├──────────┼───────────────┼───────────────────────────────────┼─────────────┤
│ branches │ COMPOSITE     │ {"region_code":"WEST",            │ b1c2d3e4... │
│          │               │  "branch_code":"BR-001"}          │             │
│ branches │ COMPOSITE     │ {"region_code":"WEST",            │ e5f6g7h8... │
│          │               │  "branch_code":"BR-002"}          │             │
│ branches │ COMPOSITE     │ {"region_code":"EAST",            │ i9j0k1l2... │
│          │               │  "branch_code":"BR-001"}          │             │
└──────────┴───────────────┴───────────────────────────────────┴─────────────┘

Source: employees table (FK to branches)
┌─────────────────────────────────────────────────────────────────────────────┐
│ emp_id  │ name       │ region_code │ branch_code │ department              │
├─────────┼────────────┼─────────────┼─────────────┼─────────────────────────┤
│ EMP-001 │ Alice      │ WEST        │ BR-001      │ Sales                   │
│ EMP-002 │ Bob        │ EAST        │ BR-001      │ Engineering             │
└─────────┴────────────┴─────────────┴─────────────┴─────────────────────────┘
                             │             │
                             └──────┬──────┘
                                    │
                              Composite FK
                                    │
                                    ▼
                          BUILD COMPOSITE KEY JSON
                          {"region_code":"WEST","branch_code":"BR-001"}
                                    │
                                    ▼
                          LOOKUP IN REGISTRY
                                    │
                                    ▼
                          GET: b1c2d3e4... (single target key)

Target: employees table (RESOLVED)
┌─────────────────────────────────────────────────────────────────────────────┐
│ emp_id     │ name       │ branch_id    │ department                         │
├────────────┼────────────┼──────────────┼────────────────────────────────────┤
│ e1f2g3...  │ Alice      │ b1c2d3e4...  │ Sales                              │
│ h4i5j6...  │ Bob        │ i9j0k1l2...  │ Engineering                        │
└────────────┴────────────┴──────────────┴────────────────────────────────────┘
                               │
                               └── Single FK column resolved from composite!
```

### Go Implementation

```go
// Composite key registration during transform
func (t *Transformer) registerCompositeKeyMapping(
    ctx context.Context,
    entityName string,
    sourceKeyParts map[string]string,
    targetKey string,
    batchID uuid.UUID,
) error {
    return t.keyRegistry.RegisterMapping(ctx, &KeyMapping{
        EntityName:     entityName,
        SourceKeyType:  KeyTypeComposite,
        SourceKeyParts: sourceKeyParts,
        TargetKeyValue: targetKey,
        BatchID:        batchID,
    })
}

// Usage during branches transform
func (t *Transformer) transformBranch(ctx context.Context, record *Record, batchID uuid.UUID) (*TransformedRecord, error) {
    // Extract source composite key
    regionCode := record.GetString("region_code")
    branchCode := record.GetString("branch_code")
    
    // Generate new target key
    targetKey := uuid.New().String()
    
    // Register composite mapping
    err := t.registerCompositeKeyMapping(ctx, "branches", map[string]string{
        "region_code": regionCode,
        "branch_code": branchCode,
    }, targetKey, batchID)
    if err != nil {
        return nil, err
    }
    
    // Build transformed record
    transformed := &TransformedRecord{
        Data: map[string]interface{}{
            "branch_id": targetKey,
            "name":      record.GetString("name"),
            "address":   record.GetString("address"),
        },
    }
    
    return transformed, nil
}
```

### SQL Implementation

```sql
-- Step 1: Register composite key during transform
INSERT INTO keymapping.KeyMappings (EntityName, SourceKeyType, SourceKeyValue, TargetKeyValue, BatchID)
VALUES (
    'branches', 
    'COMPOSITE', 
    '{"region_code":"WEST","branch_code":"BR-001"}',  -- JSON composite key
    'b1c2d3e4-5678-90ab-cdef-1234567890ab',
    @batchID
);

-- Step 2: Resolve composite FK in employees
-- Build composite key JSON from source columns, then lookup
UPDATE e
SET e.branch_id = km.TargetKeyValue
FROM target.Employees e
INNER JOIN keymapping.KeyMappings km 
    ON km.EntityName = 'branches'
    AND km.SourceKeyType = 'COMPOSITE'
    AND km.SourceKeyValue = (
        '{"region_code":"' + e.region_code + 
        '","branch_code":"' + e.branch_code + '"}'
    )
WHERE e.BatchID = @batchID;

-- After resolution, drop the temporary composite columns
ALTER TABLE target.Employees DROP COLUMN region_code;
ALTER TABLE target.Employees DROP COLUMN branch_code;
```

---

## Pattern 4: Self-Referential Foreign Key

### Scenario

A table references itself (e.g., employees with manager relationship).

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    SELF-REFERENTIAL FK RESOLUTION                            │
└─────────────────────────────────────────────────────────────────────────────┘

Source: employees table
┌─────────────────────────────────────────────────────────────────────────────┐
│ employee_id │ name         │ manager_id   │ level                           │
├─────────────┼──────────────┼──────────────┼─────────────────────────────────┤
│ EMP-001     │ Alice (CEO)  │ NULL         │ 1   ◄── Root (no manager)       │
│ EMP-002     │ Bob (VP)     │ EMP-001      │ 2   ◄── Reports to Alice        │
│ EMP-003     │ Carol (Mgr)  │ EMP-002      │ 3   ◄── Reports to Bob          │
│ EMP-004     │ Dave (Eng)   │ EMP-003      │ 4   ◄── Reports to Carol        │
└─────────────┴──────────────┴──────────────┴─────────────────────────────────┘
       │              │              │
       │              │              │
       PK gets      Name stays    FK also gets
       new key                    new key (lookup PK)

Transform: Register PK mappings
┌─────────────────────────────────────────────────────────────────────────────┐
│                         KEY MAPPING REGISTRY                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│ employees │ EMP-001 │ a1b2c3d4-...  │  (Alice's new ID)                     │
│ employees │ EMP-002 │ e5f6g7h8-...  │  (Bob's new ID)                       │
│ employees │ EMP-003 │ i9j0k1l2-...  │  (Carol's new ID)                     │
│ employees │ EMP-004 │ m3n4o5p6-...  │  (Dave's new ID)                      │
└─────────────────────────────────────────────────────────────────────────────┘

Initial Load: New PK, but source manager_id
┌─────────────────────────────────────────────────────────────────────────────┐
│ employee_id  │ name         │ manager_id   │ level                          │
├──────────────┼──────────────┼──────────────┼────────────────────────────────┤
│ a1b2c3d4-... │ Alice (CEO)  │ NULL         │ 1                              │
│ e5f6g7h8-... │ Bob (VP)     │ EMP-001      │ 2  ◄── Source FK, needs update │
│ i9j0k1l2-... │ Carol (Mgr)  │ EMP-002      │ 3  ◄── Source FK, needs update │
│ m3n4o5p6-... │ Dave (Eng)   │ EMP-003      │ 4  ◄── Source FK, needs update │
└──────────────┴──────────────┴──────────────┴────────────────────────────────┘

FK Resolution: Lookup source manager_id in SAME entity's key mappings
┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                              │
│   Bob's manager_id: EMP-001  ──┐                                            │
│                                │   LOOKUP in employees mappings              │
│                                ▼                                             │
│   Registry: EMP-001 → a1b2c3d4-...                                          │
│                                │                                             │
│                                ▼                                             │
│   UPDATE Bob SET manager_id = 'a1b2c3d4-...'                                │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘

Final Result: All self-references resolved
┌─────────────────────────────────────────────────────────────────────────────┐
│ employee_id  │ name         │ manager_id   │ level                          │
├──────────────┼──────────────┼──────────────┼────────────────────────────────┤
│ a1b2c3d4-... │ Alice (CEO)  │ NULL         │ 1  ◄── Still NULL (root)       │
│ e5f6g7h8-... │ Bob (VP)     │ a1b2c3d4-... │ 2  ◄── Now points to Alice     │
│ i9j0k1l2-... │ Carol (Mgr)  │ e5f6g7h8-... │ 3  ◄── Now points to Bob       │
│ m3n4o5p6-... │ Dave (Eng)   │ i9j0k1l2-... │ 4  ◄── Now points to Carol     │
└──────────────┴──────────────┴──────────────┴────────────────────────────────┘
```

### Configuration

```yaml
relationships:
  - name: employees_manager
    child_entity: employees
    parent_entity: employees    # Same entity - self-referential!
    type: SELF_REFERENTIAL
    
    source:
      fk_column: manager_id     # FK column to update
      pk_column: employee_id    # PK column for reference
      
    target:
      fk_column: manager_id
      pk_column: employee_id
      
    resolution:
      strategy: REGISTRY_LOOKUP
      null_handling: PRESERVE   # Keep NULL for root nodes
      not_found_handling: SET_NULL  # Orphans get NULL manager
```

### SQL Implementation

```sql
-- Self-referential FK resolution
-- Uses the same entity's key mappings
UPDATE e
SET e.manager_id = km.TargetKeyValue
FROM target.Employees e
INNER JOIN keymapping.KeyMappings km 
    ON km.EntityName = 'employees'  -- Same entity!
    AND km.SourceKeyValue = e.manager_id
WHERE e.BatchID = @batchID
  AND e.manager_id IS NOT NULL;  -- Preserve NULLs for root nodes
```

---

## Pattern 5: Cross-Reference Validation

### Scenario

Validating that all FK references were successfully resolved.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    FK RESOLUTION VALIDATION                                  │
└─────────────────────────────────────────────────────────────────────────────┘

Post-Resolution Validation Checks:

1. ORPHAN CHECK: Find records where FK wasn't resolved
   ┌─────────────────────────────────────────────────────────────────────────┐
   │ SELECT t.txn_id, t.account_id                                          │
   │ FROM target.Transactions t                                              │
   │ LEFT JOIN target.Accounts a ON t.account_id = a.account_id             │
   │ WHERE t.BatchID = @batchID                                              │
   │   AND a.account_id IS NULL                                              │
   │   AND t.account_id IS NOT NULL                                          │
   └─────────────────────────────────────────────────────────────────────────┘
   
2. REGISTRY COVERAGE: Find unresolved keys in registry
   ┌─────────────────────────────────────────────────────────────────────────┐
   │ SELECT t.txn_id, t.account_id AS UnresolvedFK                          │
   │ FROM target.Transactions t                                              │
   │ LEFT JOIN keymapping.KeyMappings km                                    │
   │     ON km.EntityName = 'accounts'                                       │
   │     AND km.SourceKeyValue = t.account_id                               │
   │ WHERE t.BatchID = @batchID                                              │
   │   AND km.MappingID IS NULL                                              │
   │   AND t.account_id LIKE 'ACC-%'  -- Still has source format            │
   └─────────────────────────────────────────────────────────────────────────┘

3. FORMAT VALIDATION: Ensure FKs match target format
   ┌─────────────────────────────────────────────────────────────────────────┐
   │ SELECT COUNT(*) AS SourceFormatRemaining                                │
   │ FROM target.Transactions                                                │
   │ WHERE BatchID = @batchID                                                │
   │   AND account_id LIKE 'ACC-%'  -- Source format pattern                │
   └─────────────────────────────────────────────────────────────────────────┘

Validation Results:
┌─────────────────────────────────────────────────────────────────────────────┐
│                          FK RESOLUTION REPORT                                │
├─────────────────────────────────────────────────────────────────────────────┤
│ Entity: transactions                                                        │
│ Relationship: transactions → accounts (account_id)                          │
│ ───────────────────────────────────────────────────────────────────────────│
│ Total Records:        300,000,000                                           │
│ FK Resolved:          299,900,000 (99.97%)                                  │
│ FK NULL (expected):        50,000 (0.02%)                                   │
│ FK Unresolved:            50,000 (0.02%) → QUARANTINED                     │
│                                                                              │
│ Unresolved Sample:                                                          │
│   txn_id: a1b2c3...  account_id: ACC-DELETED-001                           │
│   txn_id: d4e5f6...  account_id: ACC-INVALID-002                           │
│   (Parent account was quarantined during validation)                        │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## High-Volume Optimization Strategies

### Strategy 1: Segmented Processing

For Tier 1 tables (300M+ rows), process in segments to manage memory and enable parallelism.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    SEGMENTED FK RESOLUTION                                   │
└─────────────────────────────────────────────────────────────────────────────┘

Key Mapping Registry: 15M account mappings
Transactions Table: 300M rows to update

Step 1: Segment by first character of FK
┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                              │
│  Segment 0-3:  ~75M rows   ──▶  Worker 1                                    │
│  Segment 4-7:  ~75M rows   ──▶  Worker 2                                    │
│  Segment 8-B:  ~75M rows   ──▶  Worker 3                                    │
│  Segment C-F:  ~75M rows   ──▶  Worker 4                                    │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘

Step 2: Each worker loads segment-specific cache
┌─────────────────────────────────────────────────────────────────────────────┐
│ Worker 1 Cache:                                                             │
│ ┌─────────────────────────────────────────────────────────────────────────┐│
│ │ SELECT SourceKeyValue, TargetKeyValue                                   ││
│ │ FROM keymapping.KeyMappings                                             ││
│ │ WHERE EntityName = 'accounts'                                           ││
│ │   AND LEFT(SourceKeyValue, 1) IN ('0','1','2','3')                     ││
│ └─────────────────────────────────────────────────────────────────────────┘│
│ ~3.75M mappings in memory                                                   │
└─────────────────────────────────────────────────────────────────────────────┘

Step 3: Process transactions in batches
┌─────────────────────────────────────────────────────────────────────────────┐
│ Worker 1 - Batch Processing:                                                │
│                                                                              │
│  Batch 1: 50,000 rows WHERE account_id LIKE '0%' OR account_id LIKE '1%'   │
│           → UPDATE using cached mappings                                    │
│           → ~100ms                                                          │
│                                                                              │
│  Batch 2: 50,000 rows WHERE account_id LIKE '2%' OR account_id LIKE '3%'   │
│           → UPDATE using cached mappings                                    │
│           → ~100ms                                                          │
│                                                                              │
│  ... (1,500 batches per segment)                                            │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘

Parallelism Result:
┌─────────────────────────────────────────────────────────────────────────────┐
│ Sequential: 4 segments × 1,500 batches × 100ms = 600 seconds (10 min)      │
│ Parallel:   1,500 batches × 100ms = 150 seconds (2.5 min)                  │
│ Speedup: 4x                                                                 │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Strategy 2: Set-Based SQL with Partitioned Tables

```sql
-- Leverage table partitioning for parallel FK resolution
-- Assuming transactions is partitioned by transaction_date

-- Parallel execution hint (SQL Server)
UPDATE t WITH (TABLOCK)
SET t.account_id = km.TargetKeyValue
FROM target.Transactions t
INNER JOIN keymapping.KeyMappings km 
    ON km.EntityName = 'accounts'
    AND km.SourceKeyValue = t.account_id
WHERE t.BatchID = @batchID
  AND t.$PARTITION.PF_TransactionDate(t.transaction_date) = @partitionNumber
OPTION (MAXDOP 8);  -- 8 parallel threads

-- Execute for each partition in parallel from Airflow
```

### Strategy 3: Staging Table Approach

```sql
-- For very large updates, stage the mappings first
-- Creates a targeted mapping table with indexes

-- Step 1: Create staging mapping table
SELECT 
    t.PrimaryKey,
    t.account_id AS SourceFK,
    km.TargetKeyValue AS TargetFK
INTO #TransactionFKMappings
FROM target.Transactions t
INNER JOIN keymapping.KeyMappings km 
    ON km.EntityName = 'accounts'
    AND km.SourceKeyValue = t.account_id
WHERE t.BatchID = @batchID;

-- Step 2: Create clustered index on staging table
CREATE CLUSTERED INDEX IX_PK ON #TransactionFKMappings(PrimaryKey);

-- Step 3: Update from staging (very fast with index alignment)
UPDATE t
SET t.account_id = m.TargetFK
FROM target.Transactions t
INNER JOIN #TransactionFKMappings m ON t.PrimaryKey = m.PrimaryKey;

-- Step 4: Clean up
DROP TABLE #TransactionFKMappings;
```

---

## Error Handling and Recovery

### Quarantine Flow for Unresolved FKs

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    FK RESOLUTION ERROR HANDLING                              │
└─────────────────────────────────────────────────────────────────────────────┘

Scenario: Transaction references account that was quarantined during validation

┌─────────────────────────────────────────────────────────────────────────────┐
│ 1. Account ACC-PROBLEM had validation error                                 │
│    → Quarantined, NOT migrated to target                                    │
│    → NO key mapping registered                                              │
│                                                                              │
│ 2. Transaction TXN-001 references ACC-PROBLEM                               │
│    → FK resolution attempts lookup                                          │
│    → No mapping found!                                                       │
│                                                                              │
│ 3. Based on configuration:                                                  │
│                                                                              │
│    not_found_handling: QUARANTINE                                           │
│    ┌─────────────────────────────────────────────────────────────────────┐ │
│    │ INSERT INTO quarantine.QuarantinedRecords                           │ │
│    │ (SourceTable, SourceID, RawData, ValidationErrors, Status)          │ │
│    │ VALUES (                                                             │ │
│    │   'transactions',                                                    │ │
│    │   'TXN-001',                                                         │ │
│    │   '{"txn_id":"TXN-001","account_id":"ACC-PROBLEM",...}',           │ │
│    │   '[{"field":"account_id","rule":"fk_resolution",                   │ │
│    │     "message":"FK ACC-PROBLEM not found in accounts mappings",      │ │
│    │     "suggestion":"Verify account ACC-PROBLEM migration"}]',         │ │
│    │   'PENDING'                                                          │ │
│    │ );                                                                    │ │
│    └─────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│    not_found_handling: SET_NULL                                             │
│    ┌─────────────────────────────────────────────────────────────────────┐ │
│    │ UPDATE target.Transactions                                          │ │
│    │ SET account_id = NULL                                               │ │
│    │ WHERE txn_id = 'TXN-001-new-uuid';                                  │ │
│    │                                                                      │ │
│    │ -- Log for review                                                   │ │
│    │ INSERT INTO audit.FKResolutionLog                                   │ │
│    │ (Entity, RecordID, FKColumn, OriginalValue, Resolution)             │ │
│    │ VALUES ('transactions', 'TXN-001-new', 'account_id',                │ │
│    │         'ACC-PROBLEM', 'SET_NULL');                                 │ │
│    └─────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│    not_found_handling: REJECT                                               │
│    ┌─────────────────────────────────────────────────────────────────────┐ │
│    │ -- Fail the batch                                                   │ │
│    │ THROW 50001, 'FK resolution failed: ACC-PROBLEM not found', 1;     │ │
│    └─────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Recovery After Parent Fix

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    CASCADING FK RESOLUTION RECOVERY                          │
└─────────────────────────────────────────────────────────────────────────────┘

1. Data steward corrects quarantined account ACC-PROBLEM

2. Account re-validated, passes, transforms with new key:
   ┌─────────────────────────────────────────────────────────────────────────┐
   │ INSERT INTO keymapping.KeyMappings                                      │
   │ (EntityName, SourceKeyValue, TargetKeyValue, BatchID)                   │
   │ VALUES ('accounts', 'ACC-PROBLEM', 'newly-generated-uuid', @newBatch);  │
   └─────────────────────────────────────────────────────────────────────────┘

3. Account loaded to target

4. Re-run FK resolution for quarantined transactions:
   ┌─────────────────────────────────────────────────────────────────────────┐
   │ -- Find transactions quarantined due to ACC-PROBLEM                     │
   │ SELECT QuarantineID, RawData                                            │
   │ FROM quarantine.QuarantinedRecords                                      │
   │ WHERE SourceTable = 'transactions'                                      │
   │   AND ValidationErrors LIKE '%ACC-PROBLEM%'                             │
   │   AND Status = 'PENDING';                                               │
   │                                                                         │
   │ -- Re-process these records through transform → load → FK resolve       │
   └─────────────────────────────────────────────────────────────────────────┘

5. Transaction now resolves successfully with new account UUID
```

---

## Monitoring and Metrics

### FK Resolution Dashboard Metrics

```yaml
# Prometheus metrics for FK resolution

# Counter: Total FK resolution attempts
fk_resolution_attempts_total:
  labels: [entity, relationship, outcome]
  # outcome: resolved, quarantined, set_null, rejected

# Gauge: Current unresolved FKs
fk_resolution_unresolved_count:
  labels: [entity, relationship]

# Histogram: FK resolution batch duration
fk_resolution_batch_duration_seconds:
  labels: [entity, relationship]
  buckets: [0.1, 0.5, 1, 5, 10, 30, 60]

# Counter: Key mapping registry size
key_mapping_registry_size:
  labels: [entity]
```

### Sample Dashboard Queries

```sql
-- FK Resolution Health by Entity
SELECT 
    r.EntityName,
    r.RelationshipName,
    COUNT(*) AS TotalRecords,
    SUM(CASE WHEN r.Status = 'RESOLVED' THEN 1 ELSE 0 END) AS Resolved,
    SUM(CASE WHEN r.Status = 'QUARANTINED' THEN 1 ELSE 0 END) AS Quarantined,
    SUM(CASE WHEN r.Status = 'SET_NULL' THEN 1 ELSE 0 END) AS SetNull,
    CAST(SUM(CASE WHEN r.Status = 'RESOLVED' THEN 1 ELSE 0 END) AS FLOAT) / 
        COUNT(*) * 100 AS ResolutionRate
FROM audit.FKResolutionLog r
WHERE r.ResolvedAt >= DATEADD(day, -1, GETUTCDATE())
GROUP BY r.EntityName, r.RelationshipName
ORDER BY ResolutionRate ASC;

-- Key Mapping Registry Stats
SELECT 
    EntityName,
    SourceKeyType,
    COUNT(*) AS MappingCount,
    MIN(CreatedAt) AS FirstMapping,
    MAX(CreatedAt) AS LastMapping
FROM keymapping.KeyMappings
GROUP BY EntityName, SourceKeyType
ORDER BY MappingCount DESC;
```

---

## CLI Commands

```bash
# Resolve all FKs for an entity
migrator resolve-fks --entity=transactions --batch-id=<uuid>

# Resolve specific relationship
migrator resolve-fks --entity=transactions --relationship=fk_account

# Dry-run mode (show what would be updated)
migrator resolve-fks --entity=transactions --dry-run

# Verify FK resolution (find orphans)
migrator verify-fks --entity=transactions --fail-on-orphan

# List unresolved FKs
migrator list-unresolved-fks --entity=transactions

# Retry FK resolution for quarantined records
migrator retry-fk-quarantine --entity=transactions --batch-id=<uuid>
```
