# ADR-001: Quarantine and Correct Pattern for Data Migration

## Status

**Accepted**

## Context

We need to migrate legacy data from an existing SQL Server database to a new target system. The legacy data has known quality issues including:

- Inconsistent data formats (e.g., account numbers with varying lengths)
- Missing required fields
- Orphaned records with broken referential integrity
- Business rule violations accumulated over years of operation
- Invalid status combinations

Traditional migration approaches either:
1. **Fail-fast**: Stop migration on first error, requiring manual intervention
2. **Skip-and-log**: Skip invalid records, risking data loss
3. **Force-migrate**: Apply default values, potentially corrupting data integrity

We need an approach that ensures data quality while maintaining migration progress and providing visibility into data issues.

## Decision

We will implement the **Quarantine and Correct** pattern for data migration.

### Pattern Description

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Extract   │────▶│   Validate  │────▶│  Transform  │────▶ Target
└─────────────┘     └──────┬──────┘     └─────────────┘
                           │
                      Invalid
                           │
                           ▼
                    ┌─────────────┐     ┌─────────────┐
                    │ Quarantine  │────▶│   Correct   │────┐
                    └─────────────┘     └─────────────┘    │
                           ▲                               │
                           └───────────────────────────────┘
                                    Revalidate
```

### Key Characteristics

1. **Isolation**: Invalid records are isolated in a quarantine database, not blocking valid data flow
2. **Transparency**: Full visibility into validation failures with detailed error information
3. **Correctability**: Structured process for reviewing and correcting quarantined data
4. **Auditability**: Complete history of corrections and revalidation attempts
5. **Automation**: Support for auto-correction rules for known, deterministic fixes

## Consequences

### Positive

- **No data loss**: All records are accounted for (migrated or quarantined)
- **Continuous progress**: Valid data migrates while invalid data is queued for review
- **Data quality improvement**: Forces attention to data quality issues
- **Audit trail**: Complete history of all corrections for compliance
- **Parallel workflows**: Data stewards can correct records while migration continues
- **Measurable quality**: Clear metrics on validation pass rates and quarantine volumes

### Negative

- **Increased complexity**: Additional databases and workflows to manage
- **Storage overhead**: Quarantine database requires additional storage
- **Operational burden**: Requires data steward resources for correction
- **Extended timeline**: Full migration completion depends on quarantine resolution
- **Learning curve**: Team needs to understand quarantine workflow

### Mitigations

| Risk | Mitigation |
|------|------------|
| High quarantine volume | Implement auto-correction rules for common issues |
| Correction bottleneck | Provide bulk correction tools and prioritization |
| Extended timeline | Set SLAs for quarantine resolution; escalation process |
| Complexity | Comprehensive documentation and training |

## Alternatives Considered

### 1. Fail-Fast Migration

**Rejected because**: Would halt migration on first error, significantly extending timeline and requiring constant operator intervention.

### 2. Skip and Log

**Rejected because**: Risk of permanent data loss; no structured process for recovery; compliance concerns.

### 3. Default Value Substitution

**Rejected because**: Could introduce incorrect data into target system; masks underlying data quality issues; potential financial/regulatory impact.

### 4. Pre-Migration Data Cleansing

**Rejected because**: Requires modifying production legacy system; high risk; may not be feasible for all data issues.

## References

- [Data Migration Patterns - Martin Fowler](https://martinfowler.com/articles/data-migration.html)
- [Enterprise Integration Patterns - Invalid Message Channel](https://www.enterpriseintegrationpatterns.com/patterns/messaging/InvalidMessageChannel.html)
