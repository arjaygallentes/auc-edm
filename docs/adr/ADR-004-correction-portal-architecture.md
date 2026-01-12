# ADR-004: Correction Portal Architecture

## Status

**Accepted**

## Context

The quarantine and correct pattern requires a user interface for data stewards to:

- View quarantined records with validation errors
- Apply corrections to individual records
- Perform bulk corrections using predefined rules
- Resubmit corrected records for revalidation
- Track correction history and metrics

## Decision

We will implement a **Go-based web application** with server-side rendering and a REST API.

### Technology Choices

| Component | Technology | Rationale |
|-----------|------------|-----------|
| Backend | Go 1.21+ | Consistent with migration services |
| HTTP Router | net/http (Go 1.22+) | Standard library |
| Templates | html/template | Server-side rendering |
| CSS | Tailwind CSS | Rapid UI development |
| JavaScript | Alpine.js | Lightweight interactivity |
| Auth | OIDC/OAuth2 | Enterprise SSO |

### Architecture

```
┌────────────────────────────────────────────────────────┐
│                  Correction Portal                      │
│                                                         │
│  ┌───────────────────────────────────────────────────┐ │
│  │                  Web UI Layer                      │ │
│  │  Dashboard | Record List | Record Detail | Bulk   │ │
│  └───────────────────────────────────────────────────┘ │
│                          │                              │
│  ┌───────────────────────▼───────────────────────────┐ │
│  │                  REST API Layer                    │ │
│  │  GET /api/v1/quarantine                           │ │
│  │  GET /api/v1/quarantine/{id}                      │ │
│  │  POST /api/v1/quarantine/{id}/correct             │ │
│  │  POST /api/v1/quarantine/{id}/revalidate          │ │
│  │  POST /api/v1/quarantine/bulk-correct             │ │
│  └───────────────────────────────────────────────────┘ │
│                          │                              │
│  ┌───────────────────────▼───────────────────────────┐ │
│  │                 Service Layer                      │ │
│  │  QuarantineService | ValidationService | Audit    │ │
│  └───────────────────────────────────────────────────┘ │
│                          │                              │
│  ┌───────────────────────▼───────────────────────────┐ │
│  │                Repository Layer                    │ │
│  │  QuarantineRepo | AuditRepo | ConfigRepo          │ │
│  └───────────────────────────────────────────────────┘ │
│                          │                              │
│                   ┌──────▼──────┐                       │
│                   │  SQL Server │                       │
│                   └─────────────┘                       │
└─────────────────────────────────────────────────────────┘
```

### Key Features

1. **Dashboard**: Metrics showing pending, in-review, corrected, resolved counts
2. **Record List**: Paginated, filterable list of quarantined records
3. **Record Detail**: Side-by-side view of original vs corrected data
4. **Bulk Correction**: Wizard for applying rules to multiple records

### Security Controls

| Control | Implementation |
|---------|----------------|
| Authentication | OIDC with enterprise IdP |
| Authorization | Role-based (Viewer, Editor, Admin) |
| Audit Logging | All corrections logged with user ID |
| Data Masking | Sensitive fields masked by default |
| CSRF Protection | Token-based CSRF protection |

### API Examples

```go
// GET /api/v1/quarantine?status=PENDING&page=1&size=20
type ListResponse struct {
    Data       []QuarantineRecord `json:"data"`
    Page       int                `json:"page"`
    TotalCount int                `json:"total_count"`
}

// POST /api/v1/quarantine/{id}/correct
type CorrectionRequest struct {
    CorrectedData map[string]interface{} `json:"corrected_data"`
    Notes         string                 `json:"notes"`
}
```

## Consequences

### Positive

- **Consistency**: Same language (Go) as migration services
- **Simplicity**: Server-side rendering reduces complexity
- **Security**: Template escaping prevents XSS
- **Performance**: Lightweight stack
- **Deployment**: Single binary deployment

### Negative

- **UI Interactivity**: Limited compared to SPA frameworks
- **Mobile Experience**: Not optimized for mobile devices

### Mitigations

| Risk | Mitigation |
|------|------------|
| Limited interactivity | Alpine.js for essential interactions |
| Mobile experience | Responsive design with Tailwind |

## Alternatives Considered

### React/Next.js SPA
**Rejected**: Adds frontend complexity; overkill for internal tool.

### Django Admin
**Rejected**: Python inconsistent with Go services.

### Low-Code Platform (Retool)
**Rejected**: Vendor dependency; data security concerns.

### CLI-Only Interface
**Rejected**: Poor UX for data stewards; difficult bulk operations.

## References

- [Go html/template Package](https://pkg.go.dev/html/template)
- [Tailwind CSS](https://tailwindcss.com/)
- [Alpine.js](https://alpinejs.dev/)
