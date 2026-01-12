# Entity Configuration Guide

## Overview

This document describes how to configure entities for the tiered migration system.

---

## Configuration File Structure

```yaml
# configs/entities.yaml

version: "1.0"
defaults:
  extract:
    batch_size: 10000
    parallelism: 4
  validate:
    batch_size: 5000
  load:
    batch_size: 10000

entities:
  # Tier 1: High Volume (>100M rows)
  - name: transactions
    tier: 1
    source:
      database: LegacyDB
      schema: dbo
      table: Transactions
    target:
      database: TargetDB
      schema: dbo
      table: Transactions
    primary_key: transaction_id
    estimated_rows: 350000000
    dependencies: [accounts, customers]
    config:
      extract:
        strategy: partition_parallel
        partition_column: transaction_date
        partition_interval: "1 month"
        batch_size: 50000
        parallelism: 8
      validate:
        strategy: streaming
        buffer_size: 10000
      load:
        strategy: bulk_insert
        batch_size: 50000
        use_tablock: true

  - name: audit_logs
    tier: 1
    source:
      database: LegacyDB
      schema: audit
      table: Logs
    primary_key: log_id
    estimated_rows: 500000000
    config:
      extract:
        strategy: partition_parallel
        partition_column: log_id
        partition_type: hash
        partition_count: 100
        batch_size: 100000
        parallelism: 12

  # Tier 2: Medium Volume (1M-100M rows)
  - name: accounts
    tier: 2
    source:
      database: LegacyDB
      schema: dbo
      table: Accounts
    primary_key: account_id
    estimated_rows: 15000000
    dependencies: [customers, branches]
    config:
      extract:
        strategy: cursor_batch
        order_column: account_id
        batch_size: 10000
        parallelism: 4
      validate:
        strategy: batch
        batch_size: 5000

  - name: customers
    tier: 2
    source:
      database: LegacyDB
      schema: dbo
      table: Customers
    primary_key: customer_id
    estimated_rows: 8000000
    dependencies: [branches, regions]
    config:
      extract:
        strategy: cursor_batch
        order_column: customer_id

  - name: orders
    tier: 2
    source:
      database: LegacyDB
      schema: sales
      table: Orders
    primary_key: order_id
    estimated_rows: 25000000
    dependencies: [customers, products]

  # Tier 3: Low Volume (<1M rows)
  - name: branches
    tier: 3
    source:
      database: LegacyDB
      schema: ref
      table: Branches
    primary_key: branch_code
    estimated_rows: 500
    config:
      extract:
        strategy: full_load

  - name: currencies
    tier: 3
    source:
      database: LegacyDB
      schema: ref
      table: Currencies
    primary_key: currency_code
    estimated_rows: 180

  - name: regions
    tier: 3
    source:
      database: LegacyDB
      schema: ref
      table: Regions
    primary_key: region_id
    estimated_rows: 50

  - name: status_codes
    tier: 3
    source:
      database: LegacyDB
      schema: ref
      table: StatusCodes
    primary_key: status_code
    estimated_rows: 100

  - name: products
    tier: 3
    source:
      database: LegacyDB
      schema: catalog
      table: Products
    primary_key: product_id
    estimated_rows: 50000
```

---

## Tier Classification Rules

### Automatic Tier Assignment

```go
func ClassifyTier(estimatedRows int64) int {
    switch {
    case estimatedRows > 100_000_000:
        return 1 // High volume
    case estimatedRows > 1_000_000:
        return 2 // Medium volume
    default:
        return 3 // Low volume
    }
}
```

### Manual Override

Always specify tier explicitly for:
- Tables with complex extraction logic
- Tables with specific performance requirements
- Tables with unusual data patterns

---

## Extraction Strategies

### partition_parallel (Tier 1)

Best for: Tables >100M rows with good partition column

```yaml
extract:
  strategy: partition_parallel
  partition_column: created_date      # Date or numeric column
  partition_interval: "1 month"       # For date columns
  # OR
  partition_type: hash
  partition_count: 100                # For numeric columns
  parallelism: 8                      # Concurrent workers
```

### cursor_batch (Tier 2)

Best for: Tables 1M-100M rows

```yaml
extract:
  strategy: cursor_batch
  order_column: id                    # Unique, indexed column
  batch_size: 10000
  parallelism: 4
```

### full_load (Tier 3)

Best for: Tables <1M rows

```yaml
extract:
  strategy: full_load
  batch_size: 10000                   # Optional, defaults to all
```

---

## Dependency Management

### Declaration

```yaml
entities:
  - name: transactions
    dependencies: [accounts, customers]  # Must complete first
    
  - name: accounts
    dependencies: [customers, branches]
    
  - name: customers
    dependencies: [branches]             # Reference data first
    
  - name: branches
    dependencies: []                     # No dependencies
```

### Execution Order

```
Phase 1 (Tier 3 - No Dependencies):
  branches, currencies, regions, status_codes
  
Phase 2 (Tier 3 - With Dependencies):
  products (depends on: categories)
  
Phase 3 (Tier 2 - Core Entities):
  customers (depends on: branches, regions)
  accounts (depends on: customers, branches)
  orders (depends on: customers, products)
  
Phase 4 (Tier 1 - High Volume):
  transactions (depends on: accounts, customers)
  audit_logs (depends on: none, but runs last)
```

---

## Validation Rules per Entity

```yaml
# configs/rules/transactions.yaml
entity: transactions
version: "1.0"

rules:
  schema:
    - field: transaction_id
      type: string
      required: true
      pattern: "^TXN-[0-9]{12}$"
      
    - field: amount
      type: decimal
      required: true
      min: 0.01
      max: 999999999.99
      precision: 2
      
    - field: transaction_date
      type: datetime
      required: true
      min: "2000-01-01"
      max: "now"
      
    - field: status
      type: string
      required: true
      enum: [PENDING, COMPLETED, FAILED, REVERSED]

  business:
    - name: completed_requires_completion_date
      condition: "status == 'COMPLETED' && completion_date == null"
      severity: error
      message: "Completed transactions must have completion date"
      
    - name: amount_within_account_limit
      condition: "amount > account.daily_limit"
      severity: warning
      message: "Amount exceeds account daily limit"

  referential:
    - name: account_exists
      foreign_key:
        field: account_id
        references:
          table: accounts
          field: account_id
      severity: error
      
    - name: customer_exists
      foreign_key:
        field: customer_id
        references:
          table: customers
          field: customer_id
      severity: error
```

---

## Auto-Correction Rules

```yaml
# configs/rules/auto_corrections.yaml
entity: transactions
auto_corrections:
  - name: normalize_status
    error_pattern: "Invalid.*status"
    mappings:
      "P": "PENDING"
      "C": "COMPLETED"
      "F": "FAILED"
      "R": "REVERSED"
      
  - name: fix_negative_amount
    error_pattern: "Amount.*negative"
    condition: "amount < 0"
    action: "abs(amount)"
    requires_review: true           # Flag for manual verification
    
  - name: default_currency
    error_pattern: "currency.*required"
    condition: "currency == null || currency == ''"
    action: "set(currency, 'USD')"
```

---

## Monitoring Configuration

```yaml
# Per-entity alerting thresholds
monitoring:
  transactions:
    quarantine_rate_threshold: 0.05   # Alert if >5% quarantined
    extract_duration_threshold: 14400  # Alert if >4 hours
    
  accounts:
    quarantine_rate_threshold: 0.02   # Stricter for core entity
    extract_duration_threshold: 3600
    
  default:
    quarantine_rate_threshold: 0.10
    extract_duration_threshold: 7200
```
