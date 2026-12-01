# Lakehouse Data Platform

A local, production-shaped data platform for batch and streaming pipelines: S3-compatible
storage, an Apache Iceberg lakehouse, Spark, Trino and Airflow, all in Docker Compose.

> **Status: week 1, base environment.** The pipelines are built on top of this platform
> in later weeks: a GitHub Archive batch lakehouse, then an e-wallet CDC streaming pipeline.

## Architecture

```mermaid
flowchart LR
    AF["Airflow 3.3<br/>(LocalExecutor)"]
    SC["Spark 4.0<br/>Spark Connect"]
    TR["Trino 484"]
    IR["Iceberg REST catalog"]
    OS[("RustFS<br/>S3-compatible storage")]

    AF -- "pyspark-client (gRPC)" --> SC
    AF -- SQL --> TR
    SC -- table metadata --> IR
    TR -- table metadata --> IR
    SC -- "data files (S3A)" --> OS
    TR -- data files --> OS
    IR -- metadata files --> OS
```

| Service | Role | From your machine |
|---|---|---|
| `object-store` | RustFS, S3-compatible storage. Buckets: `raw`, `warehouse` | S3 API http://localhost:9000, console http://localhost:9001 |
| `iceberg-rest` | Iceberg REST catalog, SQLite-backed | http://localhost:8181/v1/config |
| `trino` | SQL engine for the Iceberg catalog `lake` | http://localhost:8090 |
| `spark` | Spark Connect server with Iceberg and S3A | `sc://localhost:15002`, UI http://localhost:4040 |
| `airflow-*` | API server and UI, scheduler, DAG processor, Postgres metadata DB | http://localhost:8080 |

Logins are in `.env`: the S3 keys for the RustFS console, and `AIRFLOW_ADMIN_USER` /
`AIRFLOW_ADMIN_PASSWORD` for Airflow.

## Prerequisites

- Docker Desktop with the WSL 2 backend (Windows), or Docker Engine with Compose v2.
- At least 16 GB of RAM for Docker (20 GB recommended). On Windows, put this in
  `%UserProfile%\.wslconfig`, then run `wsl --shutdown`:

  ```ini
  [wsl2]
  memory=20GB
  ```

- About 10 GB of free disk for images. The first Spark build downloads about 600 MB of jars,
  mostly the AWS SDK bundle.

## Quick start

```bash
cp .env.example .env      # then change the secrets (PowerShell: Copy-Item .env.example .env)
docker compose build
docker compose up -d
docker compose ps         # wait until airflow-apiserver is healthy (1-2 min on first start)
```

### Smoke test

The `platform_smoke_test` DAG checks the buckets, writes an Iceberg table through Spark Connect
with an idempotent `MERGE`, and reads it back through Trino. To run it, open Airflow, unpause
the DAG and trigger it. You can also run it from the CLI:

```bash
docker compose exec airflow-scheduler airflow dags unpause platform_smoke_test
docker compose exec airflow-scheduler airflow dags trigger platform_smoke_test
```

Then query the table yourself:

```bash
docker compose exec trino trino --catalog lake --execute "SELECT * FROM platform.smoke_test"
```

### Spark from your laptop

```bash
pip install -r requirements-dev.txt
python -c "from jobs.common.spark import get_spark; get_spark().sql('SHOW NAMESPACES').show()"
```

## Pipeline: GH Archive to bronze

[GH Archive](https://www.gharchive.org/) publishes every public GitHub event as one gzipped
JSON file per hour. The `gharchive_ingest` DAG runs hourly, in three tasks:

1. **download**: fetch the file and land it untouched in `s3://raw/gharchive/date=.../hour=.../`.
   The task counts the lines and rejects truncated gzip files.
2. **load**: Spark reads it with a fixed envelope schema and writes `lake.bronze.gh_events`.
   `payload` stays raw JSON text, because its shape differs per event type and has changed over
   the years. The table is partitioned by `hours(ingest_hour)`, and each run replaces only its
   own partition (`overwritePartitions()`), so re-running an hour never duplicates rows.
3. **check**: Trino compares bronze with the download. Row counts must match, and event ids
   must be unique and non-null.

The schedule uses `CronDataIntervalTimetable`, because Airflow 3 cron schedules have no data
interval by default. Files appear about 65 minutes after the hour starts, so early attempts
404 and the task retries.

### First backfill: 2026-11-29, 24 hours

| Metric | Value |
|---|---|
| Events | 97,343 (3,784 to 4,531 per hour) |
| Raw files | about 125 MB of gzip |
| Bronze | about 118 MB of Parquet, 1 file per hour |
| Duplicate event ids | 0, including after re-running an hour |
| Task time per hour | download 2.5 s, load 3.0 s, check 0.7 s on average |
| Whole day | 24 runs in about 80 s (3 runs in parallel) |

Recent GH Archive files are small: about 5 MB per hour in November 2026, against about
150 MB per hour in November 2024, and they no longer contain `PushEvent`. Recent hours are used
for development, and a 2024 window is planned for scale tests.

Re-run any window (one backfill per DAG at a time):

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id gharchive_ingest \
  --from-date 2026-11-29T00:00:00 --to-date 2026-11-29T23:00:00 --reprocess-behavior completed
```

## Profiles

`COMPOSE_PROFILES` in `.env` decides which optional services start:

- Empty: only the core services (storage, catalog and Trino).
- `batch`: core plus Spark and Airflow. This is the default.
- `stream`: Kafka, Debezium, Flink and ClickHouse. It arrives with the streaming project.

## Design decisions

- **Iceberg REST catalog.** Every engine shares one catalog over HTTP, with no Hive Metastore.
  The Apache Iceberg REST fixture image is backed by SQLite, which is enough for one laptop. In
  production, Apache Polaris, Lakekeeper, AWS Glue or Unity Catalog would take its place.
  SQLite allows one writer at a time, so the catalog uses a single JDBC connection with a busy
  timeout. Without them, parallel hourly runs failed with `SQLITE_BUSY`.
- **RustFS instead of MinIO.** MinIO's community edition went source-only, and its repository
  was archived in April 2026. Every component uses the plain S3 API, so switching the storage
  only means changing an endpoint and credentials.
- **Spark Connect.** Airflow and your laptop use the thin `pyspark-client`. They need no JVM
  and are decoupled from Spark's classpath. The trade-offs: there is no RDD API, and Python
  UDFs need the same Python version on the client and the server.
- **HadoopFileIO through S3A in Spark.** Spark already needs S3A to read raw files. Iceberg
  reuses it, so only one AWS SDK sits on the classpath: the version Hadoop 3.4.1 was built
  against. On AWS, `S3FileIO` would be the better choice.
- **Fits a 32 GB laptop.** Profiles keep idle services off, and memory limits cap Trino at 4 GB
  and Spark at 6 GB.
- **Security basics.** All ports are bound to `127.0.0.1`, and secrets live in a git-ignored
  `.env`.

## Repository layout

```text
airflow/dags/        DAGs
jobs/                Spark job code (runs through Spark Connect)
infra/spark/         Spark image and spark-defaults.conf
infra/trino/         Trino catalog config
infra/airflow/       Airflow image and extra Python packages
tests/               DAG integrity tests (run in CI)
.github/workflows/   CI: ruff, compose validation, DAG tests
```

## Troubleshooting

- **A service keeps restarting.** Read its logs with `docker compose logs -f <service>`.
- **A port is already in use.** Change the host port in `docker-compose.yml`: the middle number
  in `127.0.0.1:HOST:CONTAINER`.
- **The Spark build fails with "HADOOP_VERSION ... does not match".** The Spark base image
  changed. Update `HADOOP_VERSION` and `AWS_SDK_VERSION` in `infra/spark/Dockerfile`.
- **Start from scratch.** `docker compose down -v` deletes every volume, and with them all data.

## Roadmap

- [x] Base environment running locally, smoke test green
- [x] Ingest GitHub Archive hourly files into `raw`, then the bronze layer
- [ ] Silver and gold layers with dbt, SCD Type 2 and data tests
- [ ] Backfill, compaction and benchmarks
- [ ] E-wallet CDC streaming: Debezium, Kafka, Flink, ClickHouse
- [ ] Observability, lineage, data contracts, Kubernetes
