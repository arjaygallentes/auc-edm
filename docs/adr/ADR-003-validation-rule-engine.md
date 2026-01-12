# ADR-003: Validation Rule Engine Design

## Status

**Accepted**

## Context

The quarantine and correct pattern requires a robust validation system that can validate records against multiple rule types, provide detailed error messages, and support rule changes without code deployment.

## Decision

We will implement a **Configuration-Driven Rule Engine** with YAML-based rule definitions and a pluggable rule executor architecture.

### Rule Types

| Type | Purpose | Execution |
|------|---------|-----------|
| **Schema** | Data type, format, required fields | In-memory, fast |
| **Business** | Domain logic, constraints | Expression evaluation |
| **Referential** | FK, lookup validation | Database queries (batched) |
| **Custom** | Complex logic | Go plugins |

### Rule Definition Example

```yaml
entity: accounts
version: "1.0"

rules:
  schema:
    - field: account_number
      type: string
      required: true
      pattern: "^[0-9]{10}$"
      message: "Account number must be 10 digits"

  business:
    - name: balance_status_consistency
      condition: "status == 'CLOSED' && balance != 0"
      severity: error
      message: "Closed account has non-zero balance"
      suggestion: "Set balance to 0 or verify status"

  referential:
    - name: customer_exists
      foreign_key:
        field: customer_id
        references:
          table: customers
          field: id

auto_corrections:
    - name: pad_account_number
      error_pattern: "Account number must be 10 digits"
      action: "pad_left(account_number, 10, '0')"
```

### Go Interface

```go
type RuleEngine interface {
    LoadRules(ctx context.Context, entityType string) error
    Execute(ctx context.Context, record *Record) ([]ValidationError, error)
}

type ValidationError struct {
    Field      string   `json:"field"`
    Rule       string   `json:"rule"`
    Message    string   `json:"message"`
    Severity   Severity `json:"severity"`
    Suggestion string   `json:"suggestion,omitempty"`
}
```

## Consequences

### Positive

- **Flexibility**: Rules modified without code deployment
- **Versioning**: YAML files version-controlled with audit history
- **Readability**: Non-developers can understand and review rules
- **Performance**: In-memory rule cache for fast execution
- **Extensibility**: Custom rules via Go plugin interface
- **Actionable errors**: Suggestions guide the correction process

### Negative

- **Expression language**: Need to define/adopt expression syntax
- **Complexity**: Rule engine adds architectural complexity
- **Referential performance**: Database queries required for lookups

### Mitigations

| Risk | Mitigation |
|------|------------|
| Expression complexity | Use established expr library |
| Referential performance | Batch lookups and caching |

## Alternatives Considered

### Hard-Coded Validation
**Rejected**: Requires code changes and deployment for rule modifications.

### Database-Stored Rules
**Rejected**: Harder to version control and review changes.

### External Rules Engine (Drools)
**Rejected**: Additional infrastructure dependency; overkill for requirements.

## References

- [expr - Expression Language for Go](https://github.com/expr-lang/expr)
- [Martin Fowler - Rules Engine](https://martinfowler.com/bliki/RulesEngine.html)
