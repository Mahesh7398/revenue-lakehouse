# Design: replay-safe sales revenue lakehouse
**Status:** implemented local prototype; Azure deployment proposed; optional Databricks notebook supplied.  
**Audience:** software/data engineers and reviewers.  
**Use case:** fictional revenue operations team needs consistent monthly revenue from changing orders.

## 1. Problem and requirements
Raw order events can be duplicated, delivered out of order, corrected, deleted, malformed or missing fields. A downstream dashboard must not double-count orders or resurrect deleted records. The prototype supports deterministic batch and incremental file ingestion, traceable raw/rejected data, current-state order reconstruction, monthly revenue by region/product, and read-only API access. All data is synthetic. Cents avoid binary floating-point error. This computes active order amounts, not accounting-recognized revenue.

**Acceptance criteria:** identical event replay does not change aggregates; version 3 beats late version 2; a delete remains in state and removes the order from Gold; invalid input is quarantined; two successive runs over no new files retain Bronze count and Gold values; an aggregate API must not accept arbitrary SQL; absence of a snapshot produces 503. Production targets such as p95 latency and freshness are unmeasured.

## 2. Architecture and contracts
```mermaid
flowchart LR
    S[Producer: immutable JSON] -->|file arrivals| B[Bronze: append Parquet]
    C[(Checkpoint)] --- B
    B --> V[Schema and domain validation]
    V -->|invalid| Q[Quarantine]
    V -->|valid| W[Partition by order_id, rank version]
    W --> SI[Silver: current state with tombstones]
    SI -->|UPSERT only| G[Gold: monthly sums and counts]
    G --> P[Bounded atomic SQLite snapshot]
    P --> A[FastAPI /revenue]
```
Event: event_id string, order_id string, version integer >=1, op UPSERT/DELETE, order_date ISO YYYY-MM-DD, customer_id string, region NA/EMEA/APAC, product Analytics/CRM/Support, amount_cents integer 0..10^10. Source produces complete images, including DELETE. JSON files are immutable and moved into the input directory after creation. Source versions are expected to increase per order; ties use a reproducible descending tuple (event ID, date, customer, region, product, amount, op). Real conflicting same-version records would need upstream reconciliation, not business-authoritative tie-breaking. JSON corruption is retained where Spark's parser supplies the raw record.

Gold primary key: (month, region, product). Metrics: sum of active order cents; count of active orders. Empty result is surfaced as no matching rows, not a fabricated zero.

## 3. Execution and recovery
Batch mode overwrites Bronze from the entire input; streaming mode uses available-now microbatches and durable file checkpoint to append only new paths. Separate warehouses prevent mode mixing. Retaining Bronze and checkpoint together is critical; reusing a checkpoint with a lost destination can silently lose data, so the code checks the pair exists. It cannot prove paired contents are consistent. Silver is recomputed from Bronze with a partitioned window; retaining tombstones stops stale messages resurrecting orders. Gold is rebuilt from current active state (not appended). Validity with nulls uses coalesce to false. Data quality metrics report raw, rejected, live, tombstone and aggregate-group counts. The raw and quarantine layers preserve physical duplicate events for investigation.

Parquet intermediate writes are single-writer overwrites and may be inconsistent mid-run. Only the serving snapshot is atomically replaced on the same filesystem after the aggregate and run metadata are fully written; the read-only API observes old or new SQLite file. A failed publish leaves previous serving database intact. Run again with the same checkpoint to rebuild intermediates after failure; never remove only the checkpoint. A production design needs versioned object paths, atomic catalog table commits and a pipeline-level manifest. No concurrent orchestration in this prototype.

## 4. Alternatives and trade-offs
| Decision | Chosen | Alternative | Trade-off |
|---|---|---|---|
| Ingestion | Spark file source | Kafka / Debezium | No broker setup; simulated CDC, not log capture |
| Storage | Local Parquet | Delta Lake | Free local execution without extra jars; no ACID table history |
| State | Full Bronze replay | Delta MERGE incremental | Easy correctness audit; increasing scan cost |
| Serving | SQLite aggregate snapshot | Warehouse SQL endpoint | Small independent REST demo; 10,000-group cap |
| Numeric | Integer cents | Float | Exact cents; money range/currency assumptions |
| Scheduling | CLI available-now | ADF triggers | Repeatable no billing; manual scheduling |

## 5. Optional Delta and Azure deployment
Separate Databricks notebook uses a tiny fixture, Delta tables and conditional MERGE keyed by order_id and increasing version/event ID; tombstones remain. It omits the local pipeline's full source validation and uses a simplified tie rule. It demonstrates a migration technique, not verified parity or live Azure deployment. In a production Azure migration:
- ADF parameterized pipelines: source extraction, landing, dependency triggers, retry policies, run IDs.
- ADLS Gen2: separate raw/curated/serving containers and date-partitioned immutable landing paths. MI/RBAC/ACLs, private endpoints and encrypted transport.
- Azure Databricks jobs: Spark ingest and Delta MERGE into managed Silver, Gold job triggered only after selected Silver version completes. Use Unity Catalog, permissions, retention, quality checks and metrics.
- CDC from source log via a supported connector with offset, transaction/version contract; route conflicting versions to reconciliation.
- Serve filtered aggregate through governed SQL endpoint or service behind identity/APIM; avoid collecting large output to driver.

This is a proposed deployment architecture only. Azure ADF/ADLS/Databricks resources may cost money and are not needed. Personal Databricks Free Edition is a separate optional notebook workspace, subject to limits.

## 6. Testing and observability
Unit oracle independently computes order state; Spark integration test runs three available-now executions over two files and compares every Gold group to the oracle. API tests verify valid filters, invalid month/injection-like inputs and missing snapshot. The command-line emits metrics; no persistent production telemetry. Capture the test run in CI and check for freshness, rejection spike, checkpoint failures and output reconciliation. In production add alerts, lineage, run identifiers, schema compatibility tests, load tests and backfill playbooks.

## 7. Scale and security
Local Spark uses two worker threads and four shuffle partitions. At scale, tune using observed input volume and shuffle metrics; partition by date where query pruning helps, optimize file sizes, isolate streaming state, mitigate skew and measure latency. Do not over-partition low-volume data. Source data is synthetic only. Bind API to localhost; there is no authentication, tenant isolation or TLS in prototype. Production requires IAM, read-only service credentials, audit logs, PII minimization, role-scoped views and secrets management.

## 8. Open issues
Full-replay cost; no transactional Parquet state; no real broker; no concurrent writers; no Azure billable deployment; no production SLA. Before claiming impact, capture actual test outputs and clearly label portfolio-only results.

## 9. Typed API response contracts

The REST API uses Pydantic response models for revenue rows,
aggregate revenue responses, and health metrics.

This provides runtime response validation and explicit OpenAPI
schemas, improving the API contract for downstream consumers.

An automated contract test verifies the response schema references
and integer representation of monetary values in cents.

## 10. Quarantine rejection classification

The Spark validation layer classifies invalid records using
ordered validation rules and records the first failed rule
in a rejection_reason column.

The rejection codes identify malformed records, invalid
amounts, dates, regions, products, versions and missing
identifiers.

The enhancement was verified against four invalid data
scenarios through Spark tests and against the synthetic
pipeline's rejected record.

All eight regression tests passed. Existing CDC and
replay behavior remained unchanged.
