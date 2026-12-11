# FactoryIQ

Real-Time Manufacturing Intelligence Platform

FactoryIQ is a local-first, portfolio-grade data platform for turning simulated factory operations into reliable operational and business insights. It brings streaming telemetry and batch manufacturing records through validation and analytics, then serves them to dashboards, predictive maintenance workflows, and a guarded natural-language assistant.

## Architecture

```mermaid
flowchart LR
    SIM["Synthetic factory<br/>IoT, events, inventory,<br/>maintenance, quality"]
    KAFKA["Kafka<br/>one topic per source"]
    SPARK["Spark Structured Streaming<br/>validation, dedupe, windows"]
    AIRFLOW["Airflow<br/>batch loads, backfills,<br/>daily aggregates"]
    LAKE["S3 data lake<br/>raw → cleaned → curated"]
    QUAR["Quarantine<br/>invalid records + reasons"]
    DB[("PostgreSQL warehouse<br/>star schema + risk scores")]
    ML["Feature engineering,<br/>training + scoring"]
    APP["Streamlit dashboards"]
    ASSIST["AI analytics assistant<br/>question → validated read-only SQL"]
    ANTHROPIC["Anthropic API<br/>optional"]

    SIM --> KAFKA --> SPARK
    SPARK --> LAKE
    SPARK --> QUAR
    SPARK --> DB
    AIRFLOW --> LAKE
    AIRFLOW --> DB
    LAKE --> AIRFLOW
    DB --> ML --> DB
    DB --> APP
    DB --> ASSIST
    ASSIST <--> ANTHROPIC
```

### Data flow and design decisions

1. Python simulators emit versioned JSON events to source-specific Kafka topics. JSON Schema is the initial schema format: it is easy to inspect and validate locally, while leaving room to add Avro and a schema registry if the project needs them.
2. Spark Structured Streaming reads Kafka, validates required fields and ranges, identifies duplicate and late events, computes event-time windows, and routes rejected records to quarantine with a reason. Valid events are written to the lake and the serving warehouse.
3. Airflow handles replayable historical loads, backfills, scheduled transformations, and daily aggregates. Tasks are idempotent and retryable; streaming does not depend on Airflow being continuously active.
4. The lake uses `raw`, `cleaned`, and `curated` prefixes. Local development uses an S3-compatible service (MinIO); AWS deployment can replace it with S3 without changing the logical layers.
5. PostgreSQL serves a dimensional warehouse: production, downtime, quality, maintenance, and inventory facts share machine, line, product, shift, and date dimensions. Quarantined records and model risk scores are also persisted for inspection.
6. A training pipeline creates sensor-derived features and evaluates failure-risk predictions with precision, recall, and ROC-AUC. A separate scoring path writes timestamped machine risk scores to PostgreSQL.
7. Streamlit reads warehouse views for executive, operations, maintenance, quality, and inventory pages. The analytics assistant may use the Anthropic API to interpret questions and summarize results, but SQL is constrained to approved warehouse objects, validated before execution, and run using a read-only database role.

All local services run in Docker Compose before any AWS resources are provisioned. AWS deployment is a later, optional step; use small workloads and shut down compute when idle. Secrets belong in environment variables or a local ignored env file, never in source control.

## Planned repository structure

```text
.
├── README.md
├── docker-compose.yml
├── .env.example
├── pyproject.toml
├── dags/                        # Airflow orchestration DAGs
├── docs/
│   ├── architecture.md          # Architecture decisions and deployment notes
│   └── dashboard-design.md      # Views, audiences, and KPI definitions
├── infra/
│   └── aws/                     # Low-cost AWS setup / infrastructure as code
├── sql/
│   ├── migrations/              # Warehouse DDL and schema changes
│   ├── seeds/                   # Repeatable local dimensions
│   └── queries/                 # KPI and example assistant queries
├── src/factoryiq/
│   ├── config.py                # Typed environment-backed settings
│   ├── simulator/               # Synthetic source data and fault injection
│   ├── producers/               # Kafka publishing
│   ├── schemas/                 # Packaged, versioned JSON event schemas
│   ├── contracts.py             # Source topics and schema validation
│   ├── streaming/               # Spark Structured Streaming jobs
│   │   ├── job.py               # Kafka → lake and quarantine streaming queries
│   │   ├── spark_schema.py      # Spark schemas derived from JSON contracts
│   │   └── validation.py        # Schema, missing-value, and lateness rules
│   ├── batch/                   # Batch transformations and shared ETL
│   ├── quality/                 # Validation and quarantine
│   ├── warehouse/               # PostgreSQL access and loading
│   ├── metrics/                 # OEE, reliability, quality, cost, inventory KPIs
│   ├── ml/                      # Feature engineering, training, scoring
│   ├── assistant/               # Guarded natural-language analytics
│   └── dashboard/               # Streamlit application
└── tests/
    ├── unit/
    ├── integration/
    └── fixtures/
```

## Local development foundation

The initial Compose stack provides PostgreSQL, single-node Kafka in KRaft mode, and MinIO for S3-compatible local object storage. The credentials in `.env.example` are for local development only.

```bash
cp .env.example .env
docker compose up -d
docker compose ps
docker compose exec postgres pg_isready -U factoryiq -d factoryiq
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
curl --fail http://localhost:9000/minio/health/live

python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
python -m pytest
```

PostgreSQL and Kafka expose health checks; MinIO's live endpoint is checked by Compose. PostgreSQL is available on `localhost:5432`, Kafka on `localhost:9092`, MinIO's S3 API on `localhost:9000`, and its console on `localhost:9001`. Run `docker compose down` to stop services; named volumes preserve local data. Use `docker compose down -v` only when intentionally deleting that data.

## PostgreSQL warehouse and KPIs

The initial migration creates machine, line, product, shift, and date dimensions; production, downtime, quality, maintenance, and inventory snapshot facts; a JSONB quarantine table; a processed-event ledger for cross-batch deduplication; and timestamped machine-failure risk scores. Fact rows retain unique source event IDs for idempotent loads. The local seed is safe to rerun and creates sample dimensions plus a date range around the current year.

With the Compose services running, apply the schema, seed dimensions, and run the KPI examples:

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U factoryiq -d factoryiq < sql/migrations/001_create_warehouse.sql
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U factoryiq -d factoryiq < sql/seeds/local_dimensions.sql
docker compose exec -T postgres psql -U factoryiq -d factoryiq < sql/queries/kpis.sql
```

`sql/queries/kpis.sql` includes OEE by line/day, leading downtime reasons, MTBF/MTTR, defect rate, production cost per good unit, approximate 30-day inventory turnover, and latest stockout risk. Ratios use `NULLIF` to avoid divide-by-zero errors. The local dimensions do not include fact data; the queries return results after the ETL components load events.

## Event contracts and Kafka producers

The five source contracts are JSON Schema Draft 2020-12 files packaged with the Python module. Events use versioned topics: `factory.sensors.v1`, `factory.machine-events.v1`, `factory.inventory.v1`, `factory.maintenance.v1`, and `factory.quality.v1`. The seeded simulator creates all five event types and can independently inject out-of-range values, duplicate IDs, late event times, and null measurements. These faults are intentionally published to Kafka for downstream quality handling rather than filtered out at the producer.

After starting the local services and installing the project, a producer can be run with:

```bash
set -a; source .env; set +a
factoryiq-produce --source sensor --count 100 --seed 42
```

Replace `sensor` with `machine_event`, `inventory`, `maintenance`, or `quality` for the other topics. Fault rates can be tuned with `--anomaly-rate`, `--duplicate-rate`, `--late-rate`, and `--missing-rate`. Run `python -m pytest` for simulator and schema contract tests.

## Spark streaming and data quality

The streaming extra requires Java 17+ and installs PySpark plus the PostgreSQL client library used by the quarantine sink. Spark resolves the Kafka and Hadoop S3A connector jars when the job starts. By default it consumes all five topics, stores source JSON in `raw/`, validated Parquet in `cleaned/`, and 5-minute sensor averages in `curated/` on MinIO. Schema/range, null-measurement, and late-event failures are written to `quarantine_event`; duplicate IDs are detected within and across Kafka microbatches using the PostgreSQL event ledger. The ledger contains one row per observed event ID, so a deployed environment should retain it for at least the Kafka replay horizon and then prune it on an agreed schedule. Event IDs include the event timestamp so separate simulator runs remain distinct.

After Kafka, MinIO, and PostgreSQL are running and the warehouse migration has been applied:

```bash
set -a; source .env; set +a
python -m pip install -e ".[streaming]"
factoryiq-stream --max-lateness-minutes 5 --trigger-seconds 10
```

Start `factoryiq-produce` in a second terminal to send events. The job keeps Spark checkpoints under `.local/spark-checkpoints`; preserve them across restarts to resume Kafka offsets and window state. Tests for pure validation rules run with `python -m pytest` and do not require Java, Spark, or live services.

## Airflow batch pipelines and backfills

Spark writes validated events as date-partitioned Parquet in `cleaned/<source>/`. The batch loader reads only partitions intersecting a requested UTC interval, stages records with Kafka provenance, checks warehouse dimension coverage, and idempotently merges production, downtime, quality, maintenance, and inventory facts. The daily task then upserts line-level availability, performance, quality, and OEE. Staging and fact keys make repeated runs safe; an unmapped dimension fails the transaction so it can be corrected before retrying.

The Airflow service uses a local SQLite metadata database and `SequentialExecutor` to keep the optional development profile small. It remains paused on first start; scheduler logs report failures. Email notifications are optional: set `FACTORYIQ_ALERT_EMAIL` and the `AIRFLOW__SMTP__*` values in `.env` to enable delivery.

```bash
docker compose --profile airflow up --build -d
docker compose ps
docker compose logs airflow
docker compose exec airflow airflow dags unpause factoryiq_daily_batch
```

In the Airflow UI at `http://localhost:8080`, inspect the generated `admin` credentials in the initial container logs, then enable or trigger `factoryiq_daily_batch`. For an explicit replay/backfill:

```bash
docker compose exec airflow airflow dags backfill factoryiq_daily_batch \
  --start-date 2025-01-01 --end-date 2025-01-07
```

The DAG loads each Airflow data interval and retries failed tasks three times. For a one-off local run without Airflow, install the batch extra and pass timezone-aware ISO-8601 bounds:

```bash
python -m pip install -e ".[batch]"
factoryiq-batch --start 2025-01-01T00:00:00Z --end 2025-01-02T00:00:00Z
```

Batch processing requires the warehouse migration and dimension seeds to be applied, and cleaned Parquet to exist in MinIO.

## Predictive maintenance

The ML extra trains a standardized logistic-regression classifier on deterministic synthetic sensor windows. Its synthetic labels represent failure within 24 hours and are generated from a latent equipment-wear signal reflected in the sensor features. Training reports held-out precision, recall, and ROC-AUC, then saves the model and metrics under the ignored `artifacts/` directory. These metrics validate the pipeline against its synthetic assumptions; they are not evidence of real-factory predictive performance.

```bash
python -m pip install -e ".[ml]"
factoryiq-ml train --samples 10000 --seed 42
```

For scoring, first run Spark and batch ETL so recent cleaned sensor events are available in `staged_event`, then load the local environment and score each machine with enough sensor records in the lookback window:

```bash
set -a; source .env; set +a
factoryiq-ml score --window-minutes 60 --minimum-records 5
```

Scores and the feature-window snapshot are upserted into `machine_failure_risk`; the stored prediction horizon is 24 hours. The scorer skips machines without enough recent readings and reports how many machines it scored.

## Dashboards and AI analytics assistant

The Streamlit app provides Executive, Operations, Maintenance, Quality, Inventory, and AI Assistant views. Historical KPI pages query the warehouse using an allowlisted set of SQL statements, read-only transactions, and a query timeout. Operations reads a bounded tail of Kafka sensor and machine-event topics directly and refreshes every 30 seconds without committing offsets, so it can show live state independently of the daily batch load.

Run the app locally with the dashboard extra:

```bash
python -m pip install -e ".[dashboard,assistant]"
set -a; source .env; set +a
streamlit run src/factoryiq/dashboard/app.py
```

Or start the dashboard profile with the local services:

```bash
docker compose --profile dashboard up --build -d
```

Open `http://localhost:8501`. Executive, maintenance, quality, and inventory pages use warehouse facts and become informative after the batch loader runs. The operations page requires Kafka topics with recent events; failure-risk columns appear after the ML scoring command has written scores. Dashboard queries are read-only by transaction, but deployments should also configure a dedicated database role with SELECT-only privileges. See [`docs/dashboard-design.md`](docs/dashboard-design.md) for view definitions and freshness behavior.

The AI Assistant converts a natural-language question into one bounded `SELECT`, validates tables, columns, functions, and query shape, executes it using a dedicated read-only PostgreSQL role with a five-second timeout, flags statistical outliers, and summarizes the bounded results. The model cannot query staging, quarantine, or event-ledger tables. Configure `ANTHROPIC_API_KEY` and optionally `ANTHROPIC_MODEL` in `.env`, then create the assistant reader role after applying the warehouse migration:

```bash
set -a; source .env; set +a
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 \
  -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -v assistant_password="$ASSISTANT_POSTGRES_PASSWORD" \
  -v database_name="$POSTGRES_DB" \
  < sql/migrations/002_assistant_readonly_role.sql
```

The local example credentials are for development only. In deployment, provision a separate SELECT-only role and secret, and do not give the assistant owner or write permissions. Anthropic API usage is optional and incurs provider charges; the assistant is not available until an API key and reader credentials are configured. Its outlier flags are simple statistical indicators, not causal findings.

## Build sequence

The project will be built and checked one component at a time:

1. Architecture and repository layout (this component)
2. Local development foundation: Python packaging, environment template, Docker Compose, and health checks (complete)
3. Event contracts, synthetic factory data, and Kafka producers (complete)
4. PostgreSQL dimensional schema, migrations, and KPI query examples (complete)
5. Stream processing, data-quality rules, and quarantine (complete)
6. Airflow batch pipelines and backfills (complete)
7. Predictive maintenance training and scoring (complete)
8. Dashboards (complete)
9. Safe natural-language analytics assistant (complete)
10. Local end-to-end test strategy, operational guidance, and optional AWS deployment notes (complete; live integration remains to be run)

Each component will include a concise test/run path before moving to the next.

## Business impact

FactoryIQ demonstrates how siloed sensor, production, quality, maintenance, and inventory data can be combined into a traceable operational picture. The intended outcomes are faster identification of downtime causes, earlier maintenance intervention, more visible quality losses, and improved inventory decisions. All source data is synthetic; results demonstrate platform capabilities rather than claims about a real factory.

## Resume-ready highlights

- Designed a local-first streaming and batch data platform using Kafka, Spark, Airflow, PostgreSQL, and an S3-compatible lake.
- Built data-quality controls for schema, range, missing, duplicate, and late-event conditions with auditable quarantine.
- Developed manufacturing KPI and predictive-maintenance pipelines, with evaluated models and warehouse-backed risk scores.
- Delivered operational dashboards and a schema-restricted, read-only natural-language analytics interface.

## Status

In development. The architecture, local foundation, versioned source contracts, synthetic event generators, Kafka publishing CLI, dimensional warehouse, KPI queries, Spark streaming/data-quality pipeline, replayable Airflow batch pipeline, synthetic predictive-maintenance training/scoring workflow, six-view Streamlit dashboard, guarded natural-language assistant, and local/AWS deployment guidance are in place. See [`docs/operations-and-deployment.md`](docs/operations-and-deployment.md) for end-to-end operations and validation steps.
