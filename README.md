# Revenue Lakehouse
A portfolio prototype for reliable sales analytics. Synthetic order change events only.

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

## Mac quickstart (no cloud account)
Install Python 3.11 and Java 17. If using Homebrew:
```bash
brew install python@3.11
brew install --cask temurin@17
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export SPARK_LOCAL_IP=127.0.0.1
python -m lakehouse.generate --orders 1000 --batch first
python -m lakehouse.pipeline --mode stream
python -m lakehouse.generate --orders 1000 --batch second
python -m lakehouse.pipeline --mode stream
python -m lakehouse.pipeline --mode stream
python -m unittest discover -s tests -v
uvicorn lakehouse.api:app --host 127.0.0.1 --port 8001
```
If you have a compatible existing Python installation, use its interpreter instead. Homebrew is optional: install Python and Temurin via their official installers. Never use an employer dataset.

Open http://127.0.0.1:8001/docs for the Swagger UI. In a second terminal:
```bash
curl http://127.0.0.1:8001/health
curl 'http://127.0.0.1:8001/revenue?region=APAC&month=2025-01'
```
Expected source counts after first run: 1000 events, 1000 active. After second run: 1006 events, 999 active, 1 tombstone, 1 rejected. Third run must not ingest again. The immutable file source simulates CDC; it is not database-log CDC. Revenue uses integer USD cents.

For independent batch mode: `python -m lakehouse.pipeline --mode batch --warehouse warehouse-batch`. Do not mix a batch warehouse with a streaming checkpoint. For a fresh demo choose new source and warehouse folders; do not delete only a checkpoint.

## Databricks (optional)
Use personal Databricks Free Edition, not a paid Azure trial. Import databricks/revenue_delta.py as a notebook and run all cells on serverless notebook compute, using a private schema you own. It has a small separate fixture and actual Delta MERGE with tombstones. The notebook is not the same source as the Mac pipeline. No Azure deployment is required. See docs/design-lakehouse.md for Azure mapping and limitations.

## Scope
Single writer, bounded aggregate export, local prototype. Spark processing runs on local worker threads, not a cloud cluster. Gold and SQLite are rebuilt, not incrementally maintained. Published SQLite is atomically replaced; parquet intermediate layers are not transactional across tables. No auth, PII, external connectivity, or production SLA. The Delta notebook is an optional learning extension.
