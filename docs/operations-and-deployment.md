# Operations, testing, and deployment

## Local end-to-end run

The local Compose stack is the supported first deployment. Docker-backed steps below
require Docker Engine and Compose; no AWS resources are needed.

1. Copy `.env.example` to `.env`, set local-only PostgreSQL and MinIO passwords, and
   optionally configure `ANTHROPIC_API_KEY` and the assistant reader credentials.
2. Start the core services and wait for the health checks:

   ```bash
   docker compose up -d
   docker compose ps
   ```

3. Apply the warehouse migration and dimension seeds:

   ```bash
   docker compose exec -T postgres psql -v ON_ERROR_STOP=1 \
     -U "$POSTGRES_USER" -d "$POSTGRES_DB" < sql/migrations/001_create_warehouse.sql
   docker compose exec -T postgres psql -v ON_ERROR_STOP=1 \
     -U "$POSTGRES_USER" -d "$POSTGRES_DB" < sql/seeds/local_dimensions.sql
   ```

4. Install the extras for the processes you intend to run. Start the Spark job in one
   terminal, then publish synthetic events in another:

   ```bash
   python -m pip install -e ".[streaming,batch,ml,dashboard,assistant]"
   set -a; source .env; set +a
   factoryiq-stream --max-lateness-minutes 5 --trigger-seconds 10
   ```

   ```bash
   set -a; source .env; set +a
   factoryiq-produce --source sensor --count 100 --seed 42
   factoryiq-produce --source machine_event --count 100 --seed 42
   factoryiq-produce --source inventory --count 100 --seed 42
   factoryiq-produce --source maintenance --count 100 --seed 42
   factoryiq-produce --source quality --count 100 --seed 42
   ```

5. Once Spark has written cleaned Parquet, run the batch pipeline for the event interval.
   The interval must overlap the generated event timestamps:

   ```bash
   factoryiq-batch --start 2025-01-01T00:00:00Z --end 2026-01-01T00:00:00Z
   ```

   For a current-time run, substitute an interval covering the timestamps produced by the
   simulator. The Airflow profile can schedule and retry the same interval-based pipeline.
6. To use the assistant, create its dedicated reader role as described in the README.
   Train and score the predictive-maintenance model if risk scores are desired, then start
   the dashboard:

   ```bash
   factoryiq-ml train --samples 10000 --seed 42
   factoryiq-ml score --window-minutes 60 --minimum-records 5
   streamlit run src/factoryiq/dashboard/app.py
   ```

   The model training command does not need live data; scoring does. The assistant also
   requires a valid Anthropic key and incurs API usage charges.

`docker compose logs -f postgres kafka minio` shows core service logs. For the optional
dashboard and Airflow profiles, use `docker compose --profile dashboard up --build -d` and
`docker compose --profile airflow up --build -d`, then inspect them with
`docker compose logs -f dashboard` or `docker compose logs -f airflow`. Stop services with
`docker compose down`; named volumes retain state. `docker compose down -v` deletes local
service data.

## Validation and testing

Fast checks, which do not require Docker, Java, external APIs, or AWS:

```bash
ruff check .
python -m pytest
python -m compileall -q src tests
```

The unit suite covers simulator contracts, transformations, data quality, SQL guardrails,
read-only query execution behavior, and dashboard helpers. The assistant's model response
is tested with a stub; those tests do not call Anthropic.

For an integration run, follow the local end-to-end steps and verify:

- Compose reports PostgreSQL, Kafka, and MinIO healthy.
- Generated events appear in Kafka; malformed and duplicate events are represented in
  quarantine or deduplication behavior, not silently loaded as valid facts.
- Spark creates `cleaned/` Parquet and curated outputs in the configured lake bucket.
- The batch loader can be rerun for the same interval without duplicate fact rows.
- Dashboard KPI pages show loaded data, and Operations reflects recent machine events.
- The assistant SQL is bounded and displayed to the user; attempts at DML, unapproved
  tables, columns, functions, subqueries, or multi-statement SQL are rejected.
- A database write through the assistant reader role fails, and a valid assistant query
  succeeds when its API key is configured.

Live cloud services, Docker-backed integration, and Anthropic API behavior have not been
validated by the unit suite. Run the integration steps in an environment with Docker,
Java 17+, the required API key, and the intended service profiles enabled.

## Operational controls

- Keep `.env` local and untracked; use a secret manager in hosted environments. Rotate
  credentials before any shared deployment.
- Use a separate SELECT-only PostgreSQL role for assistant access. The SQL migration grants
  access to the existing public-schema tables; rerun it as the schema owner after creating
  new tables so default privileges remain effective.
- Inspect `quarantine_event` and Spark/Airflow logs after a source or schema change.
  Correct source data or contracts before replaying affected partitions.
- Preserve Spark checkpoints and Kafka offsets for normal restarts. For an intentional
  replay, use a bounded Airflow/batch interval and confirm the staging and fact-table
  idempotency keys before changing retention or checkpoint paths.
- Back up PostgreSQL and lake data before schema migrations or retention changes. Restore
  tests should be performed before treating backups as a recovery plan.
- Apply statement timeouts and query-size limits to interactive workloads. Monitor
  PostgreSQL connections/storage, Kafka consumer lag, Spark failures, Airflow task retries,
  quarantine volume, and dashboard freshness.

## Optional low-cost AWS deployment

This is a deployment outline, not provisioned infrastructure. The repository does not yet
include Terraform, CloudFormation, or a tested AWS environment. Managed Kafka and Airflow,
always-on databases, and container compute can exceed free-tier allowances; estimate the
current regional charges before creating resources and set an AWS Budget alert first.

1. **Identity and secrets:** Use a dedicated AWS account or sandbox, least-privilege IAM
   roles, and Secrets Manager or Parameter Store for database and Anthropic credentials.
   Do not commit credentials or place them in container images.
2. **Data lake:** Create an encrypted S3 bucket with public access blocked. Keep raw,
   cleaned, and curated prefixes; add lifecycle rules to expire disposable raw/test data
   and retain curated data only as long as needed.
3. **Warehouse:** Create a private RDS PostgreSQL instance in private subnets with encryption,
   backups, and security-group access only from the workload. Apply the SQL migrations and
   seeds from a controlled deployment task, then provision separate application and
   assistant reader roles.
4. **Messaging and compute:** For a low-cost prototype, keep Kafka local and run bounded
   producer/streaming experiments locally while using S3/RDS for shared data. For an
   always-on hosted pipeline, use Amazon MSK or a secured Kafka deployment and ECS tasks
   for producers, Spark jobs, and the dashboard. MSK and continuous Spark compute are not
   assumed to be free. Configure private networking and narrowly scoped security groups.
5. **Orchestration:** Use a scheduled ECS task for simple batch runs. Adopt MWAA only if
   Airflow's orchestration needs justify its fixed service cost; it is not required for
   this platform's interval-based batch CLI.
6. **Observability and lifecycle:** Send container and job logs to CloudWatch, configure
   alarms for task failures, database storage/connections, consumer lag, and quarantine
   growth, and stop or delete nonproduction compute when idle. Review S3 lifecycle and
   RDS backup retention against recovery requirements.

Deployment-specific images, IAM policies, VPC rules, retention periods, and instance sizes
must be selected and tested for the target account and workload. Do not expose RDS or Kafka
to the public internet as a shortcut.
