# Lakehouse Data Platform

A local, production-shaped data platform for batch and streaming pipelines: S3-compatible
storage, an Apache Iceberg lakehouse, Spark, Trino and Airflow, all in Docker Compose.

> **Status: GitHub Archive batch lakehouse running end to end** (hourly ingest into bronze,
> dbt silver and gold, nightly Iceberg maintenance), scale-tested on a 5.2-million-event day
> of 2024 data ([benchmarks](benchmarks/README.md)). **In progress: e-wallet CDC streaming**
> (Postgres to Debezium to Kafka with Avro is running; Flink and ClickHouse are next).

## Architecture

```mermaid
flowchart LR
    AF["Airflow 3.3<br/>(LocalExecutor)"]
    SC["Spark 4.0<br/>Spark Connect"]
    TR["Trino 484"]
    IR["Iceberg REST catalog"]
    OS[("RustFS<br/>S3-compatible storage")]

    AF -- "pyspark-client (gRPC)" --> SC
    AF -- "SQL checks, dbt models" --> TR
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
| `wallet-db` | E-wallet Postgres (profile `stream`), logical replication on | `localhost:5433`, user `wallet` |
| `redpanda` | Kafka API broker with a Confluent-compatible schema registry | Kafka `localhost:19092`, registry http://localhost:18081 |
| `redpanda-console` | Topics, messages (Avro decoded) and schemas in the browser | http://localhost:8085 |
| `debezium` | Kafka Connect with the Debezium Postgres connector | REST http://localhost:8083 |
| `wallet-generator` | Synthetic wallet traffic, 20 operations per second by default | |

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
3. **check**: Trino compares bronze with the download. Every raw line must be accounted for
   (written, corrupt JSON, or a dropped repeated copy of an event inside the same file; GH
   Archive occasionally writes one event twice), and event ids must be unique and non-null.
   A passed check updates the `bronze_gh_events` asset.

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

## Transformations: silver and gold with dbt

The dbt project in `dbt/` runs on Trino. The `gharchive_transform` DAG is scheduled on the
`bronze_gh_events` Airflow asset, so every checked bronze hour queues a `dbt source freshness`
plus `dbt build` (models and tests in dependency order).

| Layer | Model | What it holds |
|---|---|---|
| silver | `silver_events` | Every event once, typed, without the payload |
| silver | `silver_pull_request_events`, `silver_issue_events`, `silver_releases` | Fields parsed from the payload, one model per event type |
| gold | `dim_repo` | Repository names as SCD Type 2 (`valid_from`, `valid_to`, `is_current`) |
| gold | `gold_repo_daily_activity` | Per repository and day: stars, forks, pushes, PRs opened/merged, issues, releases |
| gold | `gold_trending_repos_daily` | Top 10 repositories per day by new stars, under their current name |
| gold | `gold_event_type_daily` | Events, actors and repositories per day and event type |

How it stays correct:

- **Incremental on load time, not event time.** Models select rows by `ingested_at`, so a
  backfilled hour from last year flows through like a new one. Gold recomputes every day
  that received new events, so late events never double count.
- **Deduplication without memory blow-ups.** Bronze drops identical copies inside one file and
  counts them. Silver keeps the latest copy across files by finding it on narrow columns
  (`event_id`, `ingested_at`) and joining back. Ranking full rows with their JSON payloads
  exceeded Trino's per-query memory on a 24-hour backfill.
- **Schema drift handled in one place.** A merged pull request is `action = 'merged'` in recent
  data and `action = 'closed'` with `merged = true` in older data; `is_merged` covers both.
- **SCD2 from history, not snapshots.** `dim_repo` is rebuilt from events with a
  gaps-and-islands query, so backfills and re-runs give the same answer. A dbt snapshot only
  records what it sees when it runs.
- **Tests that found real issues:** 28 tests, including reconciliation of gold against silver,
  one current version per repository, and contiguous SCD2 versions. The `repo_id` not-null
  test surfaced ForkEvents from hidden (private) repositories; they stay in silver and are
  left out of repository models, so the test warns instead of failing.

Results on 51 bronze hours (2026-11-29 to 2026-12-03):

| Metric | Value |
|---|---|
| Events in silver | 267,939 |
| Repository-days in gold | 163,683 |
| Repositories in `dim_repo` | 144,373, of which 131 renamed in the window (for example `pypa/packaging.python.org` to `python/packaging.python.org`) |
| Full rebuild (`dbt build --full-refresh`) | about 50 s for 8 models and 28 tests |

Run dbt from your laptop against the same Trino (port 8090):

```bash
pip install "dbt-core==1.12.7" "dbt-trino==1.12.0"
cd dbt && dbt build --profiles-dir .
```

## Table maintenance and scale test

Hourly loads and dbt MERGEs leave small files, delete files and snapshots behind. The
`lakehouse_maintenance` DAG runs every night at 03:00 UTC and, for each bronze, silver and gold
table, runs Iceberg `optimize` (compaction), `expire_snapshots` and `remove_orphan_files`
(7-day retention). The logic lives in `jobs/maintenance.py`.

One day of 2024 data (2024-11-29, 5,187,969 events, 2.96 GB of gzip) went through the whole
pipeline in 20 minutes. Highlights from [benchmarks/README.md](benchmarks/README.md):

| | Before | After |
|---|---|---|
| `silver_events` on disk, after backfill, then compaction, then sorting by `repo_id` | 714 MB, 24 files, 18 delete files | 87 MB, 5 files, no delete files |
| Events per type, whole table | 0.382 s | 0.089 s |
| Events of one repository | 0.487 s, 40.7 MB read | 0.119 s, 7.5 MB read |
| Top repositories of the day | 0.395 s from silver | 0.069 s from gold |

## Project 2: e-wallet CDC (in progress)

A simulated e-wallet writes to Postgres. Debezium captures every row change from the
write-ahead log and publishes it to Kafka topics as Avro, with schemas in a registry.

```mermaid
flowchart LR
    GEN["wallet-generator<br/>top-ups, P2P, payments, refunds"] --> PG[("wallet-db<br/>Postgres, wal_level=logical")]
    PG -- "pgoutput, slot wallet_cdc" --> DBZ["Debezium<br/>Kafka Connect"]
    DBZ -- "Avro change events" --> RP["Redpanda<br/>wallet.public.* topics"]
    DBZ -- schemas --> SR["Schema registry<br/>(BACKWARD)"]
```

**The source system behaves like a wallet backend** (`wallet/`):

- Tables `users`, `wallets`, `merchants`, `transactions` and `ledger_entries`
  (`wallet/initdb/00-schema.sql`). Money is VND in `NUMERIC(18,0)`, never floating point. A
  `CHECK` keeps balances non-negative.
- Every operation is one database transaction: a `pending` row, balance updates, ledger lines,
  then `succeeded` or `failed` (`insufficient_funds`). The debit checks and updates the balance
  in one statement, so two requests cannot both spend the same money.
- **Double-entry ledger:** each succeeded transaction writes lines that sum to zero, and every
  wallet balance equals the sum of its ledger lines (`wallet/sql/ledger_checks.sql`).
- **Idempotency keys:** about 2% of requests are sent twice, as a client retry would. The
  unique index turns the second one into a no-op.

**CDC choices:**

- `pgoutput` with a publication created by the table owner. The Debezium role only has
  `LOGIN REPLICATION` and `SELECT` (least privilege).
- `REPLICA IDENTITY FULL` on `wallets` and `transactions`, so an update event carries the full
  row before and after (for example the balance before and after a payment).
- `decimal.handling.mode=precise`, so amounts stay exact decimals in Avro.
- The connector config references `${env:DEBEZIUM_DB_PASSWORD}`, which Kafka Connect resolves
  in the worker. The password never goes through the REST API.
- Avro through the Confluent converter, added to the Debezium image (`infra/debezium/`), and
  Redpanda's Confluent-compatible registry. Flink can then read the topics with its
  `debezium-avro-confluent` format.

**Verified so far:**

| Check | Result |
|---|---|
| Row counts | `ledger_entries`: 5,412 rows in Postgres, 5,412 messages in Kafka |
| Ledger invariants | 0 unbalanced transactions, 0 wallets whose balance differs from the ledger |
| Schema evolution under traffic (`wallet/drills/schema_evolution.sql`) | `ADD COLUMN channel`: registry moved to version 2 under BACKWARD compatibility, connector kept running |
| `kill -9` of Kafka Connect for 60 s under traffic | No loss: 11,846 ledger rows in Postgres = 11,846 distinct keys in Kafka. 100 events were replayed (at-least-once), so consumers must upsert by key. The replication slot held 2.4 MB of WAL meanwhile and caught up |

Run it (the CDC services need about 3 GB of RAM; stop the batch services if memory is tight):

```bash
docker compose stop spark airflow-apiserver airflow-scheduler airflow-dag-processor
docker compose --profile stream up -d --build wallet-db redpanda redpanda-console debezium wallet-cdc-init wallet-generator
docker compose --profile stream logs -f wallet-cdc-init   # "connector wallet-cdc is RUNNING"
```

## Profiles

`COMPOSE_PROFILES` in `.env` decides which optional services start:

- Empty: only the core services (storage, catalog and Trino).
- `batch`: core plus Spark and Airflow. This is the default.
- `stream`: the e-wallet CDC services (Postgres, Redpanda, Console, Debezium, generator). Flink
  and ClickHouse will join it. Use `COMPOSE_PROFILES=batch,stream` to run everything.

## Design decisions

- **Iceberg REST catalog.** Every engine shares one catalog over HTTP, with no Hive Metastore.
  The Apache Iceberg REST fixture image is backed by SQLite, which is enough for one laptop. In
  production, Apache Polaris, Lakekeeper, AWS Glue or Unity Catalog would take its place.
  SQLite allows one writer at a time, so the catalog uses a single JDBC connection with a busy
  timeout. Without them, parallel hourly runs failed with `SQLITE_BUSY`.
- **Trino memory is set explicitly.** By default a query may use 30% of the heap. That was
  about 990 MB at 4 GB, too little for dbt on a day of 2024 data. Trino now has 6 GB and
  2 GB per query (`infra/trino/config.properties`).
- **RustFS instead of MinIO.** MinIO's community edition went source-only, and its repository
  was archived in April 2026. Every component uses the plain S3 API, so switching the storage
  only means changing an endpoint and credentials.
- **Spark Connect.** Airflow and your laptop use the thin `pyspark-client`. They need no JVM
  and are decoupled from Spark's classpath. The trade-offs: there is no RDD API, and Python
  UDFs need the same Python version on the client and the server.
- **HadoopFileIO through S3A in Spark.** Spark already needs S3A to read raw files. Iceberg
  reuses it, so only one AWS SDK sits on the classpath: the version Hadoop 3.4.1 was built
  against. On AWS, `S3FileIO` would be the better choice.
- **Fits a 32 GB laptop.** Profiles keep idle services off, and memory limits cap Trino and
  Spark at 6 GB each.
- **Security basics.** All ports are bound to `127.0.0.1`, and secrets live in a git-ignored
  `.env`.

## Repository layout

```text
airflow/dags/        DAGs
jobs/                Spark job code (runs through Spark Connect)
infra/spark/         Spark image and spark-defaults.conf
infra/trino/         Trino catalog config
infra/airflow/       Airflow image, extra Python packages and a dbt virtualenv
dbt/                 dbt project: silver and gold models, tests
benchmarks/          query benchmark script, results and write-up
wallet/              e-wallet schema, traffic generator, Debezium connector config, drills
infra/debezium/      Kafka Connect image: Debezium plus the Confluent Avro converter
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
- [x] Silver and gold layers with dbt, SCD Type 2 and data tests
- [x] Backfill, compaction and benchmarks
- [x] E-wallet source system and CDC: Postgres, Debezium, Kafka (Redpanda), Avro, schema registry
- [ ] Flink: CDC to Iceberg (upserts and deletes), real-time payment volume to ClickHouse and Grafana
- [ ] Fraud rules and daily ledger reconciliation
- [ ] Failure drills and load test for the streaming path
- [ ] Observability, lineage, data contracts, Kubernetes
