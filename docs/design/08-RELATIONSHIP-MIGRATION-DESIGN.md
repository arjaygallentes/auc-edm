# Relationship Migration Design - Surrogate Key Handling

## Overview

This document provides detailed implementation guidance for handling table relationships during high-volume database migration, with specific focus on surrogate key translation.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                    RELATIONSHIP-AWARE MIGRATION ARCHITECTURE                     │
└─────────────────────────────────────────────────────────────────────────────────┘

   LEGACY DATABASE              MIGRATION ENGINE                TARGET DATABASE
  ┌─────────────────┐         ┌─────────────────────────────┐  ┌─────────────────┐
  │                 │         │                              │  │                 │
  │  customers ─────┼────────►│  ┌────────────────────────┐ │  │  customers      │
  │  (8M)           │         │  │  KEY MAPPING SERVICE   │ │  │  (8M, new UUIDs)│
  │                 │         │  │  ┌──────────────────┐  │ │  │                 │
  │  accounts ──────┼────────►│  │  │mapping.customers │  │─┼──┼──► accounts     │
  │  (15M)          │         │  │  │mapping.accounts  │  │ │  │  (15M, new UUIDs)
  │                 │         │  │  │mapping.trans...  │  │ │  │                 │
  │  transactions ──┼────────►│  │  └──────────────────┘  │─┼──┼──► transactions │
  │  (300M)         │         │  │                        │ │  │  (300M, new UUIDs)
  │                 │         │  │  ┌──────────────────┐  │ │  │                 │
  │                 │         │  │  │ FK RESOLVER      │  │ │  │                 │
  │                 │         │  │  │ • Batch lookup   │  │ │  │                 │
  │                 │         │  │  │ • Cache layer    │  │ │  │                 │
  │                 │         │  │  │ • Parallel proc  │  │ │  │                 │
  │                 │         │  │  └──────────────────┘  │ │  │                 │
  │                 │         │  └────────────────────────┘ │  │                 │
  └─────────────────┘         └─────────────────────────────┘  └─────────────────┘
```

---

## Key Mapping Service

### Database Schema

```sql
-- Key mapping schema
CREATE SCHEMA mapping;
GO

-- Generic mapping table template (created per entity)
CREATE PROCEDURE mapping.CreateMappingTable
    @EntityName VARCHAR(100)
AS
BEGIN
    DECLARE @SQL NVARCHAR(MAX);
    SET @SQL = '
        CREATE TABLE mapping.' + QUOTENAME(@EntityName) + ' (
            LegacyID VARCHAR(100) NOT NULL,
            TargetID UNIQUEIDENTIFIER NOT NULL,
            NaturalKey VARCHAR(200) NULL,        -- For natural key lookup fallback
            MigratedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
            BatchID UNIQUEIDENTIFIER NOT NULL,
            
            CONSTRAINT PK_Mapping_' + @EntityName + ' PRIMARY KEY CLUSTERED (LegacyID),
            INDEX IX_Mapping_' + @EntityName + '_Target (TargetID),
            INDEX IX_Mapping_' + @EntityName + '_Natural (NaturalKey) WHERE NaturalKey IS NOT NULL
        ) WITH (DATA_COMPRESSION = PAGE);
    ';
    EXEC sp_executesql @SQL;
END;
GO

-- Create mapping tables for core entities
EXEC mapping.CreateMappingTable 'customers';
EXEC mapping.CreateMappingTable 'accounts';
EXEC mapping.CreateMappingTable 'products';
EXEC mapping.CreateMappingTable 'orders';
GO

-- Partitioned mapping for high-volume entities
CREATE PARTITION FUNCTION pf_MappingHash (INT)
AS RANGE LEFT FOR VALUES (
    10, 20, 30, 40, 50, 60, 70, 80, 90
);

CREATE PARTITION SCHEME ps_MappingHash
AS PARTITION pf_MappingHash
TO ([FG_Map0], [FG_Map1], [FG_Map2], [FG_Map3], [FG_Map4], 
    [FG_Map5], [FG_Map6], [FG_Map7], [FG_Map8], [FG_Map9]);

CREATE TABLE mapping.Transactions (
    LegacyID VARCHAR(100) NOT NULL,
    TargetID UNIQUEIDENTIFIER NOT NULL,
    MigratedAt DATETIME2 DEFAULT SYSUTCDATETIME(),
    BatchID UNIQUEIDENTIFIER NOT NULL,
    PartitionKey AS (ABS(CHECKSUM(LegacyID)) % 100) PERSISTED,
    
    INDEX IX_Mapping_Trans_PK CLUSTERED (PartitionKey, LegacyID),
    INDEX IX_Mapping_Trans_Target NONCLUSTERED (TargetID)
) ON ps_MappingHash(PartitionKey);
GO
```

### Go Implementation

```go
// internal/mapping/service.go

package mapping

import (
    "context"
    "database/sql"
    "fmt"
    "sync"
    "time"
    
    "github.com/google/uuid"
    lru "github.com/hashicorp/golang-lru/v2"
)

// Service provides key mapping operations
type Service struct {
    db       *sql.DB
    caches   map[string]*lru.Cache[string, uuid.UUID]
    cacheMu  sync.RWMutex
    cacheSize int
}

// NewService creates a new mapping service
func NewService(db *sql.DB, cacheSize int) (*Service, error) {
    return &Service{
        db:        db,
        caches:    make(map[string]*lru.Cache[string, uuid.UUID]),
        cacheSize: cacheSize,
    }, nil
}

// getOrCreateCache returns the cache for an entity, creating if needed
func (s *Service) getOrCreateCache(entityName string) (*lru.Cache[string, uuid.UUID], error) {
    s.cacheMu.RLock()
    cache, exists := s.caches[entityName]
    s.cacheMu.RUnlock()
    
    if exists {
        return cache, nil
    }
    
    s.cacheMu.Lock()
    defer s.cacheMu.Unlock()
    
    // Double-check after acquiring write lock
    if cache, exists = s.caches[entityName]; exists {
        return cache, nil
    }
    
    cache, err := lru.New[string, uuid.UUID](s.cacheSize)
    if err != nil {
        return nil, err
    }
    s.caches[entityName] = cache
    return cache, nil
}

// RegisterMapping stores a new key mapping
func (s *Service) RegisterMapping(ctx context.Context, entityName string, legacyID string, targetID uuid.UUID, batchID uuid.UUID) error {
    query := fmt.Sprintf(`
        INSERT INTO mapping.%s (LegacyID, TargetID, BatchID)
        VALUES (@legacyID, @targetID, @batchID)
    `, entityName)
    
    _, err := s.db.ExecContext(ctx, query,
        sql.Named("legacyID", legacyID),
        sql.Named("targetID", targetID),
        sql.Named("batchID", batchID),
    )
    
    if err == nil {
        cache, _ := s.getOrCreateCache(entityName)
        if cache != nil {
            cache.Add(legacyID, targetID)
        }
    }
    
    return err
}

// BulkRegisterMappings efficiently stores multiple mappings
func (s *Service) BulkRegisterMappings(ctx context.Context, entityName string, mappings []MappingEntry) error {
    if len(mappings) == 0 {
        return nil
    }
    
    // Use TVP for efficient bulk insert
    tvp := sql.Named("mappings", createMappingTVP(mappings))
    
    query := fmt.Sprintf(`
        INSERT INTO mapping.%s (LegacyID, TargetID, BatchID)
        SELECT LegacyID, TargetID, BatchID FROM @mappings
    `, entityName)
    
    _, err := s.db.ExecContext(ctx, query, tvp)
    
    if err == nil {
        cache, _ := s.getOrCreateCache(entityName)
        if cache != nil {
            for _, m := range mappings {
                cache.Add(m.LegacyID, m.TargetID)
            }
        }
    }
    
    return err
}

// LookupTargetID resolves a legacy ID to target ID
func (s *Service) LookupTargetID(ctx context.Context, entityName string, legacyID string) (uuid.UUID, bool, error) {
    // Check cache first
    cache, _ := s.getOrCreateCache(entityName)
    if cache != nil {
        if targetID, ok := cache.Get(legacyID); ok {
            return targetID, true, nil
        }
    }
    
    // Query database
    var targetID uuid.UUID
    query := fmt.Sprintf(`
        SELECT TargetID FROM mapping.%s WHERE LegacyID = @legacyID
    `, entityName)
    
    err := s.db.QueryRowContext(ctx, query,
        sql.Named("legacyID", legacyID),
    ).Scan(&targetID)
    
    if err == sql.ErrNoRows {
        return uuid.Nil, false, nil
    }
    if err != nil {
        return uuid.Nil, false, err
    }
    
    // Update cache
    if cache != nil {
        cache.Add(legacyID, targetID)
    }
    
    return targetID, true, nil
}

// BulkLookupTargetIDs efficiently resolves multiple legacy IDs
func (s *Service) BulkLookupTargetIDs(ctx context.Context, entityName string, legacyIDs []string) (map[string]uuid.UUID, error) {
    if len(legacyIDs) == 0 {
        return make(map[string]uuid.UUID), nil
    }
    
    result := make(map[string]uuid.UUID, len(legacyIDs))
    var missing []string
    
    // Check cache first
    cache, _ := s.getOrCreateCache(entityName)
    if cache != nil {
        for _, id := range legacyIDs {
            if targetID, ok := cache.Get(id); ok {
                result[id] = targetID
            } else {
                missing = append(missing, id)
            }
        }
    } else {
        missing = legacyIDs
    }
    
    if len(missing) == 0 {
        return result, nil
    }
    
    // Query missing from database in batches
    const batchSize = 1000
    for i := 0; i < len(missing); i += batchSize {
        end := i + batchSize
        if end > len(missing) {
            end = len(missing)
        }
        batch := missing[i:end]
        
        // Use STRING_SPLIT for efficient IN query
        query := fmt.Sprintf(`
            SELECT LegacyID, TargetID 
            FROM mapping.%s 
            WHERE LegacyID IN (SELECT value FROM STRING_SPLIT(@ids, ','))
        `, entityName)
        
        rows, err := s.db.QueryContext(ctx, query,
            sql.Named("ids", joinStrings(batch, ",")),
        )
        if err != nil {
            return nil, err
        }
        
        for rows.Next() {
            var legacyID string
            var targetID uuid.UUID
            if err := rows.Scan(&legacyID, &targetID); err != nil {
                rows.Close()
                return nil, err
            }
            result[legacyID] = targetID
            if cache != nil {
                cache.Add(legacyID, targetID)
            }
        }
        rows.Close()
    }
    
    return result, nil
}

// PreloadCache loads frequently-used mappings into memory
func (s *Service) PreloadCache(ctx context.Context, entityName string) error {
    cache, err := s.getOrCreateCache(entityName)
    if err != nil {
        return err
    }
    
    query := fmt.Sprintf(`
        SELECT LegacyID, TargetID 
        FROM mapping.%s
    `, entityName)
    
    rows, err := s.db.QueryContext(ctx, query)
    if err != nil {
        return err
    }
    defer rows.Close()
    
    count := 0
    for rows.Next() && count < s.cacheSize {
        var legacyID string
        var targetID uuid.UUID
        if err := rows.Scan(&legacyID, &targetID); err != nil {
            return err
        }
        cache.Add(legacyID, targetID)
        count++
    }
    
    return nil
}

// MappingEntry represents a key mapping
type MappingEntry struct {
    LegacyID string
    TargetID uuid.UUID
    BatchID  uuid.UUID
}

func joinStrings(strs []string, sep string) string {
    if len(strs) == 0 {
        return ""
    }
    result := strs[0]
    for i := 1; i < len(strs); i++ {
        result += sep + strs[i]
    }
    return result
}
```

---

## FK Resolution Strategies

### Strategy Configuration

```yaml
# configs/relationships.yaml

version: "1.0"

# Global settings
settings:
  default_cache_size: 1000000  # 1M entries per entity
  batch_lookup_size: 10000
  parallel_workers: 8

# Entity-specific FK configurations
entities:
  transactions:
    tier: 1
    estimated_rows: 350000000
    
    foreign_keys:
      - name: fk_account
        source_field: account_id
        target_entity: accounts
        target_field: account_id
        resolution_strategy: mapping_table
        required: true
        on_missing: quarantine
        
      - name: fk_customer
        source_field: customer_id
        target_entity: customers
        target_field: customer_id
        resolution_strategy: mapping_table
        required: true
        on_missing: quarantine
        
      - name: fk_branch
        source_field: originating_branch
        target_entity: branches
        target_field: branch_code
        resolution_strategy: natural_key  # branch_code is natural key
        natural_key_field: branch_code
        required: false
        on_missing: set_null

    # Resolution settings for this entity
    resolution:
      strategy: batch_parallel
      batch_size: 100000
      parallelism: 10
      cache_parent_entities: [accounts, customers]

  accounts:
    tier: 2
    estimated_rows: 15000000
    
    foreign_keys:
      - name: fk_customer
        source_field: customer_id
        target_entity: customers
        target_field: customer_id
        resolution_strategy: mapping_table
        required: true
        
      - name: fk_branch
        source_field: home_branch
        target_entity: branches
        target_field: branch_code
        resolution_strategy: natural_key
        natural_key_field: branch_code
        required: true
        
      - name: fk_account_type
        source_field: account_type_code
        target_entity: account_types
        target_field: type_code
        resolution_strategy: natural_key
        natural_key_field: type_code
        required: true

    resolution:
      strategy: batch_sequential
      batch_size: 50000

  customers:
    tier: 2
    estimated_rows: 8000000
    
    foreign_keys:
      - name: fk_branch
        source_field: home_branch
        target_entity: branches
        target_field: branch_code
        resolution_strategy: natural_key
        natural_key_field: branch_code
        required: true
        
      - name: fk_region
        source_field: region_code
        target_entity: regions
        target_field: region_code
        resolution_strategy: natural_key
        natural_key_field: region_code
        required: false

  # Reference entities (no FK resolution needed)
  branches:
    tier: 3
    estimated_rows: 500
    foreign_keys: []
    
  regions:
    tier: 3
    estimated_rows: 50
    foreign_keys: []
```

### FK Resolver Implementation

```go
// internal/migration/fk_resolver.go

package migration

import (
    "context"
    "encoding/json"
    "fmt"
    "sync"
    
    "github.com/google/uuid"
    "golang.org/x/sync/errgroup"
)

// FKResolver handles foreign key resolution during transformation
type FKResolver struct {
    mappingService *mapping.Service
    config         *RelationshipConfig
    entityConfig   EntityConfig
    naturalKeyLookup NaturalKeyLookupFunc
}

// NaturalKeyLookupFunc looks up target ID by natural key
type NaturalKeyLookupFunc func(ctx context.Context, entityName, naturalKey string) (uuid.UUID, bool, error)

// FKResolutionResult contains resolved FK values
type FKResolutionResult struct {
    ResolvedFKs map[string]uuid.UUID
    MissingFKs  []MissingFK
    Errors      []error
}

// MissingFK represents an unresolvable foreign key
type MissingFK struct {
    FieldName    string
    LegacyValue  string
    TargetEntity string
    Required     bool
}

// ResolveRecordFKs resolves all foreign keys for a single record
func (r *FKResolver) ResolveRecordFKs(ctx context.Context, record map[string]interface{}) (*FKResolutionResult, error) {
    result := &FKResolutionResult{
        ResolvedFKs: make(map[string]uuid.UUID),
    }
    
    for _, fkConfig := range r.entityConfig.ForeignKeys {
        legacyValue, ok := record[fkConfig.SourceField]
        if !ok || legacyValue == nil {
            if fkConfig.Required {
                result.MissingFKs = append(result.MissingFKs, MissingFK{
                    FieldName:    fkConfig.SourceField,
                    LegacyValue:  "",
                    TargetEntity: fkConfig.TargetEntity,
                    Required:     true,
                })
            }
            continue
        }
        
        legacyStr := fmt.Sprintf("%v", legacyValue)
        
        var targetID uuid.UUID
        var found bool
        var err error
        
        switch fkConfig.ResolutionStrategy {
        case "mapping_table":
            targetID, found, err = r.mappingService.LookupTargetID(ctx, fkConfig.TargetEntity, legacyStr)
            
        case "natural_key":
            targetID, found, err = r.naturalKeyLookup(ctx, fkConfig.TargetEntity, legacyStr)
            
        default:
            err = fmt.Errorf("unknown resolution strategy: %s", fkConfig.ResolutionStrategy)
        }
        
        if err != nil {
            result.Errors = append(result.Errors, fmt.Errorf("FK %s: %w", fkConfig.Name, err))
            continue
        }
        
        if !found {
            if fkConfig.Required {
                result.MissingFKs = append(result.MissingFKs, MissingFK{
                    FieldName:    fkConfig.SourceField,
                    LegacyValue:  legacyStr,
                    TargetEntity: fkConfig.TargetEntity,
                    Required:     true,
                })
            }
            continue
        }
        
        result.ResolvedFKs[fkConfig.SourceField] = targetID
    }
    
    return result, nil
}

// BatchResolveFKs resolves FKs for a batch of records
func (r *FKResolver) BatchResolveFKs(ctx context.Context, records []map[string]interface{}) ([]*FKResolutionResult, error) {
    // Collect all FK values per target entity
    fkValuesPerEntity := make(map[string]map[string]struct{})
    
    for _, fkConfig := range r.entityConfig.ForeignKeys {
        if fkConfig.ResolutionStrategy != "mapping_table" {
            continue
        }
        fkValuesPerEntity[fkConfig.TargetEntity] = make(map[string]struct{})
    }
    
    for _, record := range records {
        for _, fkConfig := range r.entityConfig.ForeignKeys {
            if fkConfig.ResolutionStrategy != "mapping_table" {
                continue
            }
            if val, ok := record[fkConfig.SourceField]; ok && val != nil {
                fkValuesPerEntity[fkConfig.TargetEntity][fmt.Sprintf("%v", val)] = struct{}{}
            }
        }
    }
    
    // Batch lookup all FK mappings
    resolvedMappings := make(map[string]map[string]uuid.UUID)
    
    for entityName, valuesSet := range fkValuesPerEntity {
        values := make([]string, 0, len(valuesSet))
        for v := range valuesSet {
            values = append(values, v)
        }
        
        mappings, err := r.mappingService.BulkLookupTargetIDs(ctx, entityName, values)
        if err != nil {
            return nil, fmt.Errorf("batch lookup for %s: %w", entityName, err)
        }
        resolvedMappings[entityName] = mappings
    }
    
    // Resolve each record using pre-fetched mappings
    results := make([]*FKResolutionResult, len(records))
    
    for i, record := range records {
        result := &FKResolutionResult{
            ResolvedFKs: make(map[string]uuid.UUID),
        }
        
        for _, fkConfig := range r.entityConfig.ForeignKeys {
            legacyValue, ok := record[fkConfig.SourceField]
            if !ok || legacyValue == nil {
                if fkConfig.Required {
                    result.MissingFKs = append(result.MissingFKs, MissingFK{
                        FieldName:    fkConfig.SourceField,
                        TargetEntity: fkConfig.TargetEntity,
                        Required:     true,
                    })
                }
                continue
            }
            
            legacyStr := fmt.Sprintf("%v", legacyValue)
            
            switch fkConfig.ResolutionStrategy {
            case "mapping_table":
                if mappings, ok := resolvedMappings[fkConfig.TargetEntity]; ok {
                    if targetID, ok := mappings[legacyStr]; ok {
                        result.ResolvedFKs[fkConfig.SourceField] = targetID
                        continue
                    }
                }
                if fkConfig.Required {
                    result.MissingFKs = append(result.MissingFKs, MissingFK{
                        FieldName:    fkConfig.SourceField,
                        LegacyValue:  legacyStr,
                        TargetEntity: fkConfig.TargetEntity,
                        Required:     true,
                    })
                }
                
            case "natural_key":
                // Natural keys are looked up directly
                targetID, found, err := r.naturalKeyLookup(ctx, fkConfig.TargetEntity, legacyStr)
                if err != nil {
                    result.Errors = append(result.Errors, err)
                } else if found {
                    result.ResolvedFKs[fkConfig.SourceField] = targetID
                } else if fkConfig.Required {
                    result.MissingFKs = append(result.MissingFKs, MissingFK{
                        FieldName:    fkConfig.SourceField,
                        LegacyValue:  legacyStr,
                        TargetEntity: fkConfig.TargetEntity,
                        Required:     true,
                    })
                }
            }
        }
        
        results[i] = result
    }
    
    return results, nil
}
```

### Parallel Batch Processor

```go
// internal/migration/parallel_fk_processor.go

package migration

import (
    "context"
    "database/sql"
    
    "github.com/google/uuid"
    "golang.org/x/sync/errgroup"
)

// ParallelFKProcessor processes high-volume FK resolution
type ParallelFKProcessor struct {
    db             *sql.DB
    stagingRepo    StagingRepository
    targetRepo     TargetRepository
    fkResolver     *FKResolver
    quarantine     QuarantineHandler
    config         ProcessorConfig
}

type ProcessorConfig struct {
    BatchSize   int
    Parallelism int
}

// ProcessEntity processes all staged records for an entity
func (p *ParallelFKProcessor) ProcessEntity(ctx context.Context, entityName string, batchID uuid.UUID) (*ProcessingStats, error) {
    stats := &ProcessingStats{}
    
    // Get total count
    totalRows, err := p.stagingRepo.CountByBatch(ctx, entityName, batchID)
    if err != nil {
        return nil, err
    }
    stats.TotalRecords = totalRows
    
    // Calculate batch boundaries
    numBatches := (totalRows + int64(p.config.BatchSize) - 1) / int64(p.config.BatchSize)
    
    // Process batches in parallel
    g, ctx := errgroup.WithContext(ctx)
    g.SetLimit(p.config.Parallelism)
    
    var statsMu sync.Mutex
    
    for i := int64(0); i < numBatches; i++ {
        batchNum := i
        offset := batchNum * int64(p.config.BatchSize)
        
        g.Go(func() error {
            batchStats, err := p.processBatch(ctx, entityName, batchID, offset, p.config.BatchSize)
            if err != nil {
                return err
            }
            
            statsMu.Lock()
            stats.ProcessedRecords += batchStats.ProcessedRecords
            stats.ResolvedRecords += batchStats.ResolvedRecords
            stats.QuarantinedRecords += batchStats.QuarantinedRecords
            statsMu.Unlock()
            
            return nil
        })
    }
    
    if err := g.Wait(); err != nil {
        return stats, err
    }
    
    return stats, nil
}

func (p *ParallelFKProcessor) processBatch(ctx context.Context, entityName string, batchID uuid.UUID, offset int64, limit int) (*ProcessingStats, error) {
    stats := &ProcessingStats{}
    
    // Fetch batch of staging records
    records, err := p.stagingRepo.FetchBatch(ctx, entityName, batchID, offset, limit)
    if err != nil {
        return nil, err
    }
    
    // Parse JSON and collect record data
    var recordData []map[string]interface{}
    for _, rec := range records {
        data, err := decompress(rec.RawData)
        if err != nil {
            continue
        }
        
        var parsed map[string]interface{}
        if err := json.Unmarshal(data, &parsed); err != nil {
            continue
        }
        
        recordData = append(recordData, parsed)
    }
    
    // Batch resolve all FKs
    resolutions, err := p.fkResolver.BatchResolveFKs(ctx, recordData)
    if err != nil {
        return nil, err
    }
    
    // Process results
    var validRecords []TransformedRecord
    var quarantineRecords []QuarantineRecord
    
    for i, resolution := range resolutions {
        stats.ProcessedRecords++
        
        if len(resolution.MissingFKs) > 0 || len(resolution.Errors) > 0 {
            // Quarantine record with FK resolution errors
            quarantineRecords = append(quarantineRecords, QuarantineRecord{
                EntityType: entityName,
                SourceID:   records[i].SourceID,
                RawData:    records[i].RawData,
                ErrorCodes: formatFKErrors(resolution),
                Status:     StatusPending,
            })
            stats.QuarantinedRecords++
            continue
        }
        
        // Apply resolved FKs to record
        transformedData := applyResolvedFKs(recordData[i], resolution.ResolvedFKs)
        
        validRecords = append(validRecords, TransformedRecord{
            SourceID: records[i].SourceID,
            TargetID: uuid.New(), // Generate new surrogate key
            Data:     transformedData,
        })
        stats.ResolvedRecords++
    }
    
    // Bulk insert valid records to target
    if len(validRecords) > 0 {
        if err := p.targetRepo.BulkInsert(ctx, entityName, validRecords); err != nil {
            return nil, err
        }
    }
    
    // Bulk insert quarantine records
    if len(quarantineRecords) > 0 {
        if err := p.quarantine.BulkQuarantine(ctx, quarantineRecords); err != nil {
            return nil, err
        }
    }
    
    return stats, nil
}

type ProcessingStats struct {
    TotalRecords       int64
    ProcessedRecords   int64
    ResolvedRecords    int64
    QuarantinedRecords int64
}

func applyResolvedFKs(record map[string]interface{}, resolvedFKs map[string]uuid.UUID) map[string]interface{} {
    result := make(map[string]interface{})
    for k, v := range record {
        result[k] = v
    }
    
    for field, targetID := range resolvedFKs {
        // Replace legacy FK with target FK
        result[field] = targetID.String()
    }
    
    return result
}
```

---

## Natural Key Lookup

### Implementation

```go
// internal/migration/natural_key_lookup.go

package migration

import (
    "context"
    "database/sql"
    "sync"
    
    "github.com/google/uuid"
    lru "github.com/hashicorp/golang-lru/v2"
)

// NaturalKeyService provides natural key lookups against target database
type NaturalKeyService struct {
    targetDB  *sql.DB
    configs   map[string]NaturalKeyConfig
    caches    map[string]*lru.Cache[string, uuid.UUID]
    cacheMu   sync.RWMutex
    cacheSize int
}

type NaturalKeyConfig struct {
    EntityName   string
    NaturalField string
    IDField      string
    TableName    string
}

// NewNaturalKeyService creates a new natural key service
func NewNaturalKeyService(targetDB *sql.DB, configs []NaturalKeyConfig, cacheSize int) (*NaturalKeyService, error) {
    svc := &NaturalKeyService{
        targetDB:  targetDB,
        configs:   make(map[string]NaturalKeyConfig),
        caches:    make(map[string]*lru.Cache[string, uuid.UUID]),
        cacheSize: cacheSize,
    }
    
    for _, cfg := range configs {
        svc.configs[cfg.EntityName] = cfg
        cache, err := lru.New[string, uuid.UUID](cacheSize)
        if err != nil {
            return nil, err
        }
        svc.caches[cfg.EntityName] = cache
    }
    
    return svc, nil
}

// Lookup finds target ID by natural key
func (s *NaturalKeyService) Lookup(ctx context.Context, entityName, naturalKey string) (uuid.UUID, bool, error) {
    // Check cache
    cache, ok := s.caches[entityName]
    if ok {
        if targetID, found := cache.Get(naturalKey); found {
            return targetID, true, nil
        }
    }
    
    // Get config
    config, ok := s.configs[entityName]
    if !ok {
        return uuid.Nil, false, fmt.Errorf("no natural key config for entity: %s", entityName)
    }
    
    // Query target database
    query := fmt.Sprintf(`
        SELECT %s FROM %s WHERE %s = @naturalKey
    `, config.IDField, config.TableName, config.NaturalField)
    
    var targetID uuid.UUID
    err := s.targetDB.QueryRowContext(ctx, query,
        sql.Named("naturalKey", naturalKey),
    ).Scan(&targetID)
    
    if err == sql.ErrNoRows {
        return uuid.Nil, false, nil
    }
    if err != nil {
        return uuid.Nil, false, err
    }
    
    // Update cache
    if cache != nil {
        cache.Add(naturalKey, targetID)
    }
    
    return targetID, true, nil
}

// PreloadAll preloads all natural key mappings for an entity
func (s *NaturalKeyService) PreloadAll(ctx context.Context, entityName string) error {
    cache, ok := s.caches[entityName]
    if !ok {
        return nil
    }
    
    config, ok := s.configs[entityName]
    if !ok {
        return fmt.Errorf("no natural key config for entity: %s", entityName)
    }
    
    query := fmt.Sprintf(`
        SELECT %s, %s FROM %s
    `, config.NaturalField, config.IDField, config.TableName)
    
    rows, err := s.targetDB.QueryContext(ctx, query)
    if err != nil {
        return err
    }
    defer rows.Close()
    
    for rows.Next() {
        var naturalKey string
        var targetID uuid.UUID
        if err := rows.Scan(&naturalKey, &targetID); err != nil {
            return err
        }
        cache.Add(naturalKey, targetID)
    }
    
    return nil
}
```

---

## Transformer Integration

### Updated Transformer

```go
// internal/migration/transformer.go

package migration

import (
    "context"
    "encoding/json"
    
    "github.com/google/uuid"
)

// Transformer transforms staging records to target format with FK resolution
type Transformer struct {
    stagingRepo       StagingRepository
    targetRepo        TargetRepository
    mappingService    *mapping.Service
    naturalKeyService *NaturalKeyService
    quarantine        QuarantineHandler
    entityConfig      EntityConfig
}

// Transform processes all staging records for an entity
func (t *Transformer) Transform(ctx context.Context, batchID uuid.UUID) (*TransformResult, error) {
    result := &TransformResult{BatchID: batchID}
    
    // Create FK resolver with both mapping and natural key support
    fkResolver := &FKResolver{
        mappingService: t.mappingService,
        entityConfig:   t.entityConfig,
        naturalKeyLookup: func(ctx context.Context, entityName, naturalKey string) (uuid.UUID, bool, error) {
            return t.naturalKeyService.Lookup(ctx, entityName, naturalKey)
        },
    }
    
    // Preload caches for parent entities
    for _, fk := range t.entityConfig.ForeignKeys {
        if fk.ResolutionStrategy == "mapping_table" {
            t.mappingService.PreloadCache(ctx, fk.TargetEntity)
        } else if fk.ResolutionStrategy == "natural_key" {
            t.naturalKeyService.PreloadAll(ctx, fk.TargetEntity)
        }
    }
    
    // Process based on tier
    if t.entityConfig.Tier == 1 {
        // Parallel processing for high-volume
        processor := &ParallelFKProcessor{
            stagingRepo: t.stagingRepo,
            targetRepo:  t.targetRepo,
            fkResolver:  fkResolver,
            quarantine:  t.quarantine,
            config: ProcessorConfig{
                BatchSize:   t.entityConfig.Config.Transform.BatchSize,
                Parallelism: t.entityConfig.Config.Transform.Parallelism,
            },
        }
        
        stats, err := processor.ProcessEntity(ctx, t.entityConfig.Name, batchID)
        if err != nil {
            return nil, err
        }
        
        result.TotalRecords = stats.TotalRecords
        result.TransformedRecords = stats.ResolvedRecords
        result.QuarantinedRecords = stats.QuarantinedRecords
        
    } else {
        // Sequential processing for lower volumes
        result = t.transformSequential(ctx, batchID, fkResolver)
    }
    
    return result, nil
}

func (t *Transformer) transformSequential(ctx context.Context, batchID uuid.UUID, fkResolver *FKResolver) *TransformResult {
    result := &TransformResult{BatchID: batchID}
    batchSize := t.entityConfig.Config.Transform.BatchSize
    
    cursor, _ := t.stagingRepo.OpenCursor(ctx, t.entityConfig.Name, batchID, batchSize)
    defer cursor.Close()
    
    var transformedBatch []TransformedRecord
    var quarantineBatch []QuarantineRecord
    
    for cursor.Next() {
        record := cursor.Record()
        result.TotalRecords++
        
        // Decompress and parse
        data, _ := decompress(record.RawData)
        var parsed map[string]interface{}
        json.Unmarshal(data, &parsed)
        
        // Resolve FKs
        resolution, _ := fkResolver.ResolveRecordFKs(ctx, parsed)
        
        if len(resolution.MissingFKs) > 0 || len(resolution.Errors) > 0 {
            quarantineBatch = append(quarantineBatch, QuarantineRecord{
                EntityType: t.entityConfig.Name,
                SourceID:   record.SourceID,
                RawData:    record.RawData,
                ErrorCodes: formatFKErrors(resolution),
            })
            result.QuarantinedRecords++
        } else {
            // Generate new target ID and register mapping
            targetID := uuid.New()
            
            t.mappingService.RegisterMapping(ctx, t.entityConfig.Name, record.SourceID, targetID, batchID)
            
            transformed := applyResolvedFKs(parsed, resolution.ResolvedFKs)
            transformed[t.entityConfig.PrimaryKey] = targetID.String()
            
            transformedBatch = append(transformedBatch, TransformedRecord{
                SourceID: record.SourceID,
                TargetID: targetID,
                Data:     transformed,
            })
            result.TransformedRecords++
        }
        
        // Flush batches
        if len(transformedBatch) >= batchSize {
            t.targetRepo.BulkInsert(ctx, t.entityConfig.Name, transformedBatch)
            transformedBatch = transformedBatch[:0]
        }
        if len(quarantineBatch) >= 1000 {
            t.quarantine.BulkQuarantine(ctx, quarantineBatch)
            quarantineBatch = quarantineBatch[:0]
        }
    }
    
    // Final flush
    if len(transformedBatch) > 0 {
        t.targetRepo.BulkInsert(ctx, t.entityConfig.Name, transformedBatch)
    }
    if len(quarantineBatch) > 0 {
        t.quarantine.BulkQuarantine(ctx, quarantineBatch)
    }
    
    return result
}

type TransformResult struct {
    BatchID            uuid.UUID
    TotalRecords       int64
    TransformedRecords int64
    QuarantinedRecords int64
}
```

---

## Performance Benchmarks

### Expected Performance by Strategy

| Strategy | Records/sec | Memory | Best For |
|----------|-------------|--------|----------|
| Row-by-row FK lookup | 100-500 | Low | Small tables, debugging |
| Batch lookup (10K) | 10,000-20,000 | Medium | Tier 2 tables |
| Parallel batch (100K) | 50,000-100,000 | High | Tier 1 tables |
| Preloaded cache + batch | 100,000-200,000 | Very High | Hot entities |

### Memory Sizing Guide

| Mapping Table Size | Cache Memory | Recommended |
|-------------------|--------------|-------------|
| 1M records | ~100MB | Full cache |
| 10M records | ~1GB | LRU cache |
| 100M records | ~10GB | Partial cache + DB lookup |
| 300M records | ~30GB | Partitioned cache + parallel lookup |

### Sample Benchmark Results

```
Entity: transactions (300M rows)
FKs: account_id (15M distinct), customer_id (8M distinct)
Hardware: 32 cores, 128GB RAM

Configuration:
  - Batch size: 100,000
  - Parallelism: 10
  - Account mappings: Fully cached (15M × 56 bytes = 840MB)
  - Customer mappings: Fully cached (8M × 56 bytes = 448MB)

Results:
  - Extraction: 300M rows in 6 hours (50K rows/sec)
  - FK Resolution: 300M rows in 4 hours (75K rows/sec)
  - Loading: 300M rows in 3 hours (100K rows/sec)
  - Total: ~13 hours
```

---

## Summary

### Decision Matrix

| Volume | FK Count | Strategy |
|--------|----------|----------|
| <1M | Any | Full cache + sequential |
| 1-100M | <5 | LRU cache + batch |
| 1-100M | >5 | Selective cache + parallel batch |
| >100M | <3 | Full parent cache + parallel batch |
| >100M | >3 | Partitioned cache + deferred resolution |

### Key Recommendations

1. **Always preload reference data (Tier 3)** - These are small and frequently referenced
2. **Use natural keys when available** - Eliminates mapping table overhead
3. **Batch lookups are essential** - Never do row-by-row FK resolution at scale
4. **Cache sizing matters** - Right-size based on available memory
5. **Parallel processing for Tier 1** - Leverage all available cores
6. **Quarantine FK failures** - Don't fail entire batches for missing references
