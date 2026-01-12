# ADR-002: Technology Stack Selection (Go, Airflow, SQL Server)

## Status

**Accepted**

## Context

We need to select technologies for implementing the data migration system with quarantine and correct pattern. Key requirements:

- **Performance**: Process millions of records efficiently
- **Reliability**: Handle failures gracefully with retry capabilities
- **Observability**: Monitor pipeline health and progress
- **Maintainability**: Easy to understand and modify
- **Integration**: Work with existing SQL Server infrastructure
- **Scheduling**: Support complex workflow orchestration

## Decision

We will use the following technology stack:

| Component | Technology | Version |
|-----------|------------|---------|
| Migration Logic | Go (Golang) | 1.21+ |
| Orchestration | Apache Airflow | 2.x |
| Database | SQL Server | 2019+ |
| Metrics | Prometheus | 2.x |
| Dashboards | Grafana | 9.x |

### Go for Migration Logic

```go
// Example: Efficient batch processing with Go
func (e *Extractor) ProcessBatch(ctx context.Context, batchSize int) error {
    records := make([]Record, 0, batchSize)
    
    g, ctx := errgroup.WithContext(ctx)
    g.SetLimit(4) // Controlled parallelism
    
    for _, record := range records {
        record := record
        g.Go(func() error {
            return e.processRecord(ctx, record)
        })
    }
    
    return g.Wait()
}
```

### Airflow for Orchestration

```python
# DAG with dependencies and error handling
with DAG('migration', schedule='0 2 * * *') as dag:
    extract >> validate >> [quarantine, transform]
    transform >> load >> cleanup
```

### SQL Server for Data Storage

```sql
-- Leverages existing infrastructure and JSON support
CREATE TABLE quarantine.QuarantinedRecords (
    QuarantineID UNIQUEIDENTIFIER PRIMARY KEY,
    RawData NVARCHAR(MAX),
    ValidationErrors NVARCHAR(MAX)
);
```

## Consequences

### Positive

#### Go
- **Performance**: Compiled language with excellent performance
- **Concurrency**: Built-in goroutines and channels
- **Memory efficiency**: Low memory footprint for batch processing
- **Single binary**: Easy deployment without runtime dependencies
- **Strong typing**: Catch errors at compile time

#### Airflow
- **Visual DAGs**: Clear visualization of workflow dependencies
- **Retry logic**: Built-in retry with exponential backoff
- **Scheduling**: Cron-based and event-driven scheduling
- **Monitoring**: Web UI for monitoring and manual intervention

#### SQL Server
- **Existing infrastructure**: Leverages current database expertise
- **JSON support**: Native JSON functions for flexible storage
- **Transactions**: ACID compliance for data integrity

### Negative

- **Go learning curve**: Team may need training
- **Airflow complexity**: Resource overhead for infrastructure
- **SQL Server cost**: Commercial database licensing

### Mitigations

| Risk | Mitigation |
|------|------------|
| Go learning curve | Team training; pair programming |
| Airflow complexity | Start simple; incremental complexity |
| SQL Server cost | Leverage existing enterprise licenses |

## Alternatives Considered

### Migration Logic Alternatives

#### Java/Spring Batch
**Rejected**: Higher memory footprint; longer startup time.

#### Python
**Rejected**: Slower execution; GIL limitations for parallelism.

### Orchestration Alternatives

#### Apache NiFi
**Rejected**: Better suited for streaming; steeper learning curve.

#### Prefect/Dagster
**Rejected**: Less mature; smaller community.

### Database Alternatives

#### PostgreSQL
**Rejected**: Would require new infrastructure.

#### MongoDB
**Rejected**: ACID requirements better served by relational DB.

## References

- [Go at Google](https://go.dev/talks/2012/splash.article)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [SQL Server JSON Support](https://docs.microsoft.com/en-us/sql/relational-databases/json/json-data-sql-server)
