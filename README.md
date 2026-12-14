# ShopStream: End-to-End Databricks Lakehouse Project

A learning implementation of a batch and file-streaming e-commerce lakehouse using Databricks, Unity Catalog, Delta Lake, SQL, PySpark, Auto Loader and Lakeflow. Built around the [Data Vidhya ShopStream walkthrough](https://datavidhya.com/learn/projects/shopstream-lakehouse-databricks/). The supplied generator, reference notebook and architecture are credited to the original project; additional notebooks and local validation are adaptations. Confirm redistribution rights before publishing the supplied materials.

**Status:** Local data and generator checks passed. The Databricks notebooks, SQL, Lakeflow pipeline, dashboard and job require execution in your workspace. No published dashboard, deployed pipeline or production performance is claimed.

## Business problem

ShopStream receives historical customer, product and order-line CSV exports plus new order events as JSON files. Finance and product analysts need daily completed-order revenue, category performance and observed customer spending without duplicate order lines or invalid quantities.

## Architecture

![Original ShopStream architecture](assets/architecture.png)

The original image is a conceptual view. The supplied walkthrough actually creates separate batch and streaming Bronze tables, separate Lakeflow tables, and a scheduled batch job. This repository preserves that structure and adds an optional combined analytics notebook; it does not assume the original dashboard already includes streaming data.

```mermaid
flowchart LR
  CSV[Historical CSV files] --> RAW[Unity Catalog raw volume]
  RAW -->|COPY INTO| B[Bronze orders customers products]
  B --> S[Silver validated data]
  S --> G[Batch Gold tables]
  G --> D[Databricks SQL dashboard]
  EV[JSON event generator] --> V[Events volume]
  V -->|Auto Loader AvailableNow| BS[Bronze streaming orders]
  BS --> SS[Silver streaming orders]
  S --> U[Combined Silver view]
  SS --> U
  U --> CG[Combined Gold tables]
  V -->|Alternative Lakeflow ingestion| LB[Pipeline streaming table]
  LB --> LS[Pipeline Silver view]
  LS --> LG[Pipeline revenue view]
  J[Lakeflow Jobs] -. schedules batch .-> B
```

The Lakeflow branch is an independent demonstration. Never union both `pipe_events_bronze` and `bronze_orders_stream` as if they were distinct events: both read the same input files. Notebook 06 uses only the imperative stream branch.

## Stack and responsibilities

| Component | Role |
|---|---|
| Python | Deterministic seed generation and simulated event feed |
| Unity Catalog | Governed `shopstream.core` namespace, tables and volumes |
| COPY INTO | Retryable file-based batch ingestion |
| Auto Loader + Structured Streaming | Incremental JSON discovery and checkpointed file ingestion |
| Delta Lake | Transactional tables, table history and time travel |
| SQL | Data quality, transformations and aggregate tables |
| Lakeflow Spark Declarative Pipelines | Managed streaming table and materialized-view dependency graph |
| Lakeflow Jobs | Task dependencies, scheduling and repair runs |
| Databricks SQL dashboards | Business metric consumption |

## Data model and measured local counts

| Dataset | Grain | Rows |
|---|---|---:|
| customers.csv | Customer | 1,000 |
| products.csv | Product variant | 197 |
| orders_2026_h1.csv | Raw order line (may repeat) | 13,717 |
| Valid deduplicated order lines | Unique line, valid quantity | 13,228 |
| Silver orders | Valid lines excluding cancelled | 11,061 |
| Completed Silver lines | Eligible revenue lines | 8,876 |

The seeded generator covers January–June 2026 (days 1–28 in each month). It produces 234 duplicated line IDs and 259 raw rows with invalid quantities. Four invalid rows are duplicate copies, so subtracting both raw counts from 13,717 would be incorrect. The source generator's docstring says 200 products; the actual deterministic result is 197.

The original event notebook creates 60 newline-delimited JSON files, each containing 25 events, at five-second intervals. The adapted notebook uses unique immutable filenames and unique order IDs for the one-event-per-order simulation. It generates 1,500 events per run. Its prices are synthetic transaction prices, not necessarily catalog prices.

## Quick start

### 1. Local setup

Python 3 only; no third-party package is required for the seed generator or tests.

```bash
python scripts/generate_seed_data.py
python tests/validate.py
```

Three synthetic CSV files are included in `data/` for convenience. Regeneration overwrites only those local files. Do not publish real customer PII.

### 2. Databricks workspace

Use [Databricks Free Edition](https://www.databricks.com/learn/free-edition) for learning. It is a quota-limited serverless environment; features, availability and concurrency limits apply. Create/import the source notebooks in a workspace folder. Run `00_setup.sql` with the permissions to create a catalog, schema and managed volumes (or create the same objects through Catalog Explorer).

- Catalog: `shopstream`
- Schema: `core`
- Raw volume: `/Volumes/shopstream/core/raw`
- Events volume: `/Volumes/shopstream/core/events`

Upload the three CSVs from `data/` to the raw volume. Set the workspace SQL/session timezone to UTC for consistent date bucketing. The historical timestamps are interpreted as UTC for this demo.

### 3. Batch ingestion — Bronze

Run `01_bronze_batch_ingestion.sql`. This adaptation explicitly declares raw string fields so the Bronze layer preserves input values and Silver performs the casts. The source uses schema inference and mergeSchema instead. `COPY INTO` remembers loaded files for its target; reruns skip already processed paths under supported conditions. It does not deduplicate duplicate business keys inside or across files. Do not overwrite loaded files in place. The supplied commands target exact seed files; for a recurring feed use distinct prefixes and appropriate patterns per dataset. Do not blindly load all CSVs into one table.

### 4. Silver quality and transformation

Run `02_silver_layer.sql`. It normalizes status, applies safe type conversion, rejects invalid quantities/prices/timestamps/statuses, converts empty coupons to null, and deduplicates normalized identical rows. Conflicting versions of a line ID are excluded rather than arbitrarily selecting a winner; a production system should quarantine and resolve them with source sequence or version. Bronze remains unchanged. The valid intermediate table retains cancellations; the final Silver table excludes them on each rebuild, so the rule persists on reruns. Product and customer uniqueness and referential checks block Gold if they fail.

The optional `07_delta_time_travel_demo.sql` operates on a separate demo table. It deletes cancelled rows and shows Delta history. On a new table version 0 represents the initial snapshot; on reruns choose the actual preceding version from `DESCRIBE HISTORY`. Time travel depends on retained files/logs, not an indefinite backup.

### 5. Gold and dashboard

Run `03_gold_layer.sql` to build three Delta tables:

| Table | Grain | Measures |
|---|---|---|
| gold_daily_revenue | Order date | Distinct orders, units, completed revenue |
| gold_category_performance | Category | Distinct orders, units, revenue, estimated gross margin |
| gold_customer_ltv | Customer | Observed completed orders and revenue |

Revenue = quantity × actual order-line selling price. Margin = revenue − quantity × catalog unit cost; this is an estimate with static costs, not accounting profit. Monetary values use DECIMAL rather than floating point. Order counts are distinct within each group and cannot be blindly summed across categories. The `ltv` table name follows the course, but the metric is observed historical revenue, not a prediction of future lifetime value. The source has no currency field; treat amounts as a single illustrative currency. Returned and cancelled lines contribute no completed revenue; no refund ledger is modeled.

Open **New → Dashboard**, name it **ShopStream Sales**, and add the three Gold datasets. Use `sql/dashboard_queries.sql` as query examples. Add a category revenue bar chart, a daily revenue trend line and a top-customer table. Choose dashboard access permissions deliberately before publishing; do not share data using elevated credentials without review. No dashboard export or live dashboard link was supplied.

### 6. Streaming ingestion

Run `04_stream_events.py` in Databricks (approximately five minutes of simulated file arrivals). Run `05_streaming_bronze.py` while it is running, then rerun after it completes. The count depends on how many files have arrived at the start of each run. A fresh stream reading exactly one feed run should eventually have 1,500 rows. The original lesson's 725 + 775 split is an example, not a timing guarantee. Preserve the checkpoint and never share it between unrelated streams; the schema tracking path is separate. Explicit schema and rescued data preserve unexpected fields for review. File-level exactly-once behavior assumes stable checkpoint, immutable input files and compatible Delta sink; it does not remove duplicate business events emitted into different files.

`AvailableNow` processes the available backlog and stops. It is incremental triggered streaming, not a 24/7 low-latency service. Schedule subsequent runs if desired, within workspace quotas.

Optional: run `06_combined_analytics.sql` after batch Silver and streaming Bronze exist. It deduplicates events by event ID, validates the dimension links, aligns columns, and creates `silver_orders_combined` plus three `gold_combined_*` tables. Historical order and live event identifiers use disjoint namespaces. The combined Gold tables are full refreshes; schedule this notebook after stream ingestion if you want a refreshed combined dashboard. This is a learning implementation, not an incremental Gold MERGE.

### 7. Lakeflow declarative pipeline (alternative)

Create an ETL pipeline `shopstream_lakeflow`, select catalog `shopstream`, schema `core`, and serverless compute. Add `pipelines/shopstream_lakeflow.py` as a transformation source. Run after JSON files exist. The graph is:

`pipe_events_bronze` (streaming table) → `pipe_events_silver` (materialized view) → `pipe_daily_revenue` (materialized view).

Lakeflow manages checkpoints and dependencies. This uses the modern `pyspark.pipelines` decorators in place of legacy `dlt` APIs. The source tutorial shows a two-node stream-only example; this adaptation adds a cleaning view. The branch does not ingest historical CSVs itself and is not unioned with the imperative event table. Use the combined analytics notebook if you want both paths in one dashboard.

### 8. Lakeflow Jobs orchestration

Create a serverless job `shopstream_daily_batch` with max concurrent runs 1 and three notebook tasks:

`bronze_ingestion` → `silver_layer` → `gold_layer`.

Set a daily schedule (example: 02:00 UTC, paused initially). The JSON in `config/job.example.json` is a Jobs API template; replace workspace notebook paths and configure any runtime-specific serverless settings before submission. The UI is the recommended setup for this learning project. For streaming plus combined refresh, create a separate job with `05_streaming_bronze` → `06_combined_analytics`, ensure batch Silver is ready, and avoid overlapping writers. No continuous SLA is promised. A successful run should show task dependencies and the expected counts; inspect failed tasks and use repair runs where appropriate.

## Reliability and design trade-offs

- Preserve raw files and Bronze for replay and audit; use immutable paths and retain checkpoints.
- Batch re-runs use file tracking and deterministic table rebuilds. Full table rebuilds are simple but increasingly expensive; a production design would use incremental updates and safe publication across dependent tables.
- Financial measures use exact decimal inputs. Reconcile the three Gold revenue totals independently and validate dimension joins before publication.
- Source event replay and duplicated business events are different failure modes. Test duplicate event IDs, malformed files, late arrivals, schema changes and checkpoint recovery in the actual workspace.
- No schema-evolution, latency, dashboard or production deployment benchmarks have been run here.

## Repository contents

```text
assets/       supplied architecture PNG
scripts/      original deterministic seed generator
data/         generated synthetic CSVs
notebooks/    setup, Bronze, Silver, Gold, streaming, combined analytics, time travel
pipelines/    Lakeflow declarative Python pipeline
config/       paused job configuration example
sql/          dashboard queries
tests/        local Python validation
docs/         deployment checklist and local validation results
reference/    supplied README and original streaming generator
```

## Verification and results

`python tests/validate.py` verifies actual CSV counts, duplicate and invalid-row counts, unique dimension IDs, referential integrity, equal revenue across independent groupings, 60 simulated files and 1,500 unique events using a mocked Databricks file interface, Python syntax and job JSON dependencies. Results are in `docs/local-validation.json`. The verified completed revenue is 1,957,482.07 illustrative currency units. This test does not run Spark, Auto Loader, Delta, Databricks SQL or Lakeflow.

## References

- [Data Vidhya ShopStream project](https://datavidhya.com/learn/projects/shopstream-lakehouse-databricks/) — supplied walkthrough and assets.
- [COPY INTO](https://docs.databricks.com/aws/en/sql/language-manual/delta-copy-into)
- [Auto Loader production guidance](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/production)
- [Auto Loader schema inference and evolution](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
- [Streaming on serverless compute](https://docs.databricks.com/aws/en/compute/serverless/streaming)
- [Lakeflow Python reference](https://docs.databricks.com/aws/en/ldp/developer/python-ref)
- [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
