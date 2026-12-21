# Revenue Lakehouse
A portfolio for reliable sales analytics. Synthetic order change events only.

## Architecture
```mermaid
flowchart LR
  A[Immutable JSON change batches] --> B[Structured Streaming Bronze Parquet]
  B --> C[Validate and rank versions]
  C --> D[Silver order state and tombstones]
  C --> Q[Quarantine]
  D --> E[Gold monthly region product aggregates]
  E --> F[Atomic SQLite serving snapshot]
  F --> G[FastAPI REST]
```
