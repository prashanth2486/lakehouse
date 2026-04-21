# Real-Time E-commerce Lakehouse (Bronze/Silver/Gold)

Interview-focused data engineering project with production-style features:
- Kafka ingestion for `orders`, `payments`, `clickstream`
- Iceberg Bronze with idempotent upserts
- Incremental dbt Silver/Gold models
- Great Expectations + monitoring gates
- Airflow orchestration with backfill parameters
- CI/CD on each commit (lint + pytest + dbt test)
- Bad-data dead-letter routing
- Metabase-ready dashboard layer

## Architecture

```mermaid
flowchart LR
  A["Airflow DAG"] --> B["Producer (target_date, batch_id)"]
  B --> C["Kafka Topic: ecommerce.events"]
  C --> D["Consumer + Schema Validation"]
  D --> E["Landing JSONL (valid)"]
  D --> F["Dead-Letter JSONL (invalid)"]
  E --> G["Iceberg Bronze MERGE (idempotent)"]
  G --> H["dbt Silver (incremental)"]
  H --> I["dbt Gold (incremental)"]
  I --> J["GX Validation"]
  J --> K["Pipeline Health Monitor (freshness + row counts)"]
  A --> L["Failure Alert Task (ONE_FAILED)"]
  I --> M["Metabase / Power BI Dashboard"]
  N["GitHub Actions CI"] --> O["ruff + pytest + dbt run/test"]
```

## Tech Stack
- Apache Kafka
- Apache Airflow
- Apache Iceberg + PySpark
- dbt (Spark adapter)
- Great Expectations
- GitHub Actions
- Metabase (dashboard option)
- Docker Compose

## Data Layers
- Bronze: `lakehouse.bronze.events_bronze`
- Silver: `lakehouse.silver_silver.stg_orders`, `lakehouse.silver_silver.stg_payments`, `lakehouse.silver_silver.stg_clickstream`
- Gold: `lakehouse.silver_gold.fct_order_payments`, `lakehouse.silver_gold.kpi_daily`

## Local Run

### 1) Start services
```bash
cd /Users/prashanth/Desktop/de/mnc-lakehouse
make up
```

### 2) Open UIs
- Airflow: http://localhost:8080 (`admin` / `admin`)
- Kafka UI: http://localhost:8088
- Metabase: http://localhost:3000

### 3) Trigger standard run
```bash
make trigger
```

### 4) Trigger backfill run (date-parameterized)
```bash
make trigger-backfill DATE=2026-04-20 BATCH_ID=backfill_20260420
```

Backfill params:
- `target_date`: logical date to reprocess.
- `batch_id`: stable id for deterministic/idempotent retries.

## What Changed (Production Upgrades)

### CI/CD (every push/PR)
- Workflow: `.github/workflows/ci.yml`
- Runs:
  - `ruff check ...`
  - `pytest tests -q`
  - fixture bootstrap to Bronze
  - `dbt deps`, `dbt run`, `dbt test`

### Monitoring + Alerts
- Freshness and row-count checks:
  - `quality/monitor_pipeline_health.py`
  - Metrics output: `monitoring/metrics/health_*.json`
- Failed DAG alerts:
  - `quality/emit_failure_alert.py`
  - Alert output: `monitoring/alerts/alert_*.json`

### Incremental + Idempotent Backfill
- Producer accepts `--event-date` and `--batch-id`.
- Events are deterministic for same `batch_id` (idempotent retries).
- Bronze loader uses Iceberg `MERGE` on `event_id`.
- dbt Silver/Gold models use incremental merge strategy.

### Bad-data Handling
- Consumer schema-validates each event.
- Invalid events are routed to:
  - `lakehouse/landing/dead_letter/dead_*.jsonl`
- Dead-letter entries include reason + raw payload + timestamp.

## Dashboard (Metabase/Power BI)

Use Gold KPI table `lakehouse.silver_gold.kpi_daily` as the semantic source.
- Starter queries: `dashboard/metabase/kpi_queries.sql`
- Snapshot generator: `dashboard/generate_kpi_snapshot.py`

Sample KPI dashboard snapshot:

![Gold KPI Dashboard](docs/images/kpi_dashboard.svg)

## Interview Highlights
- Implemented end-to-end medallion architecture with orchestration and quality gates.
- Added deterministic backfills and idempotent processing with Iceberg MERGE.
- Added operational controls: freshness checks, row-count monitors, and failure alerting.
- Added CI checks that validate Python quality and analytics transformations on each commit.
