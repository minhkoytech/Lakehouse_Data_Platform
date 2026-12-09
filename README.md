# Lakehouse Data Platform

A local, production-shaped data platform for batch and streaming pipelines: S3-compatible
storage, an Apache Iceberg lakehouse, Spark, Trino and Airflow, in Docker Compose. The batch
lakehouse also runs on Kubernetes, deployed with Terraform.

> **Status: GitHub Archive batch lakehouse running end to end** (hourly ingest into bronze,
> dbt silver and gold, nightly Iceberg maintenance), scale-tested on a 5.2-million-event day
> of 2024 data ([benchmarks](benchmarks/README.md)). **E-wallet CDC streaming running end to
> end** (Postgres to Debezium to Kafka to Flink, into Iceberg and into ClickHouse with a live
> Grafana dashboard, real-time fraud rules and a daily reconciliation). Nothing was lost or
> duplicated in six failure drills, and p95 latency stayed under 2 s up to 1,367 operations
> per second ([streaming benchmarks](benchmarks/streaming.md)). **Observability, lineage
> and data contracts in place**: SLIs measured on the data, burn-rate alerts with runbooks
> and timed alerting drills, one OpenLineage graph across batch and streaming, and data
> contracts tested in CI and hourly ([docs/observability.md](docs/observability.md)).
> **Batch lakehouse on Kubernetes**: a kind cluster with the official Airflow
> (KubernetesExecutor, a pod per task) and Trino charts, and Spark executors as pods. GH
> Archive runs end to end on it, and a kind smoke test runs in CI
> ([docs/kubernetes.md](docs/kubernetes.md)). **Deployed with Terraform**: the cluster, then
> everything in it, with no secret in a plan or in the state ([docs/terraform.md](docs/terraform.md)).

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
| `debezium` | Kafka Connect with the Debezium Postgres connector; its healthcheck restarts a stalled worker | REST http://localhost:8083 |
| `wallet-generator` | Synthetic wallet traffic, 20 operations per second by default | |
| `flink-*` | Flink 1.20 session cluster: CDC to Iceberg, analytics feed and fraud rules jobs | UI http://localhost:8082 |
| `clickhouse` | Real-time analytics store, reads the feed topic with its Kafka engine | HTTP http://localhost:8123, native `localhost:9004` |
| `grafana` | Real-time payments and platform health dashboards (anonymous read-only; admin login in `.env`) | http://localhost:3000 |
| `prometheus`, `alertmanager` | Metrics, SLO and component alerts, routing and inhibition (profile `obs`) | http://localhost:9090, http://localhost:9093 |
| `postgres-exporter`, `data-exporter` | Replication slot metrics; data freshness, end-to-end latency, Iceberg tables, contract results | scraped by Prometheus |
| `marquez`, `marquez-web` | OpenLineage backend and lineage graph UI (profile `lineage`) | API http://localhost:5000, UI http://localhost:3001 |
| `lineage-init` | Sends the lineage of the streaming jobs, declared in `lineage/streaming.yml` | |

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
- For Kubernetes only: [kind](https://kind.sigs.k8s.io/) and
  [Terraform](https://developer.hashicorp.com/terraform) 1.11 or later (Windows: `winget
  install Kubernetes.kind Hashicorp.Terraform`), and kubectl, which Docker Desktop includes.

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
table, runs Iceberg `optimize` (compaction), `expire_snapshots` and `remove_orphan_files`.
Batch tables keep 7 days of snapshots; the streaming tables `lake.wallet.*` keep 6 hours,
expired every hour by `iceberg_snapshot_expiry`
([why](docs/observability.md#iceberg-metadata-of-the-streaming-tables)). The logic lives in
`jobs/maintenance.py`.

One day of 2024 data (2024-11-29, 5,187,969 events, 2.96 GB of gzip) went through the whole
pipeline in 20 minutes. Highlights from [benchmarks/README.md](benchmarks/README.md):

| | Before | After |
|---|---|---|
| `silver_events` on disk, after backfill, then compaction, then sorting by `repo_id` | 714 MB, 24 files, 18 delete files | 87 MB, 5 files, no delete files |
| Events per type, whole table | 0.382 s | 0.089 s |
| Events of one repository | 0.487 s, 40.7 MB read | 0.119 s, 7.5 MB read |
| Top repositories of the day | 0.395 s from silver | 0.069 s from gold |

## Project 2: e-wallet CDC

A simulated e-wallet writes to Postgres. Debezium captures every row change from the
write-ahead log and publishes it to Kafka topics as Avro, with schemas in a registry. Three
Flink jobs consume them:

- one mirrors the topics into Iceberg tables `lake.wallet.*`, which Trino queries next to the
  GitHub lakehouse;
- one feeds completed transactions to ClickHouse, behind a live Grafana dashboard;
- one runs fraud rules on that feed and raises alerts within seconds.

An Airflow DAG reconciles Postgres against Iceberg and ClickHouse every day.

![Real-time payments dashboard](docs/images/wallet-realtime-dashboard.png)

```mermaid
flowchart LR
    GEN["wallet-generator<br/>top-ups, P2P, payments, refunds"] --> PG[("wallet-db<br/>Postgres, wal_level=logical")]
    PG -- "pgoutput, slot wallet_cdc" --> DBZ["Debezium<br/>Kafka Connect"]
    DBZ -- "Avro change events" --> RP["Redpanda<br/>wallet.public.* topics"]
    DBZ -- schemas --> SR["Schema registry<br/>(BACKWARD)"]
    RP --> FL["Flink 1.20<br/>debezium-avro-confluent"]
    SR --> FL
    FL -- "upsert by primary key,<br/>commit per checkpoint" --> IC[("Iceberg<br/>lake.wallet.*")]
    FL -- "completed transactions<br/>(upsert-kafka, JSON)" --> FEED["Redpanda<br/>wallet.analytics.transactions"]
    FEED -- "Kafka engine +<br/>materialized view" --> CH[("ClickHouse<br/>ReplacingMergeTree")]
    FEED --> FR["Flink fraud rules<br/>MATCH_RECOGNIZE"]
    FR -- "wallet.fraud.alerts" --> CH
    CH --> GF["Grafana<br/>dashboard"]
    AF["Airflow<br/>wallet_reconciliation"] -. "daily: Postgres =<br/>Iceberg = ClickHouse?" .-> IC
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
- `REPLICA IDENTITY FULL` on every captured table, so an update event carries the full row
  before and after (for example the balance before and after a payment). Flink needs that
  "before" image: the first job run failed on `users` updates captured without it, which led to
  the re-bootstrap runbook below.
- `decimal.handling.mode=precise`, so amounts stay exact decimals in Avro.
- The connector config references `${env:DEBEZIUM_DB_PASSWORD}`, which Kafka Connect resolves
  in the worker. The password never goes through the REST API.
- Avro through the Confluent converter, added to the Debezium image (`infra/debezium/`), and
  Redpanda's Confluent-compatible registry. Flink can then read the topics with its
  `debezium-avro-confluent` format.

**Flink job: CDC into Iceberg** (`infra/flink/sql/wallet_to_iceberg.sql`):

- One Flink SQL job (`EXECUTE STATEMENT SET`) reads the five topics with the
  `debezium-avro-confluent` format and writes five Iceberg v2 tables with a primary key and
  `write.upsert.enabled`. An insert or update replaces the row with that key, and a delete
  removes it.
- **Exactly-once into Iceberg, idempotent against replays.** Kafka offsets live in Flink's
  checkpoint, and the Iceberg sink commits on the same checkpoint (every 30 s). Debezium is
  at-least-once, and the upsert mode absorbs its replayed events.
- **PII stays out of the lakehouse.** Full names are never copied. Phone numbers arrive masked
  (`09******12`) plus a salted SHA-256 for joins; the salt comes from `PII_SALT` in `.env`.
- Debezium sends `TIMESTAMPTZ` as ISO-8601 strings; the job converts them to `TIMESTAMP_LTZ`
  (Iceberg `timestamptz`) in UTC.
- `flink-sql-submit` submits the jobs once the cluster and topics are up, then keeps watching.
  A job that is there is left alone, since a second copy would write every change twice. A
  lost one, after a JobManager restart for example, is resubmitted from its newest checkpoint
  (`infra/flink/submit.sh`, and the failure drills below).
- Every commit adds a data file and an equality-delete file per table (15 of each after 15
  checkpoints), so `lake.wallet.*` is in the nightly `lakehouse_maintenance` compaction.

**Real-time analytics: ClickHouse and Grafana:**

- **Flink job `wallet-analytics-feed`** (`infra/flink/sql/wallet_analytics_feed.sql`) keeps
  each transaction's final state (`succeeded` or `failed`), drops the transient `pending`
  rows, and writes flat JSON to `wallet.analytics.transactions` with `upsert-kafka`, keyed by
  `txn_id`. It has its own consumer group from the earliest offset, so the feed carries the
  full history and restarts independently of the Iceberg job.
- **ClickHouse reads the topic itself** (`infra/clickhouse/initdb/01-wallet.sql`). A Kafka
  engine table consumes it, and a materialized view writes each block into `wallet.transactions`,
  a `ReplacingMergeTree`. A replayed transaction is a second row with the same sorting key; it
  collapses in background merges, and the dashboard reads with `FINAL` for exact numbers.
  Messages that do not parse go to `wallet.transactions_errors` instead of stopping the
  consumer (`kafka_handle_error_mode = 'stream'`).
- **End-to-end latency is measured, not guessed.** Each row records `ingested_at`. The time
  from `created_at` (Postgres commit) to `ingested_at` covers Postgres, Debezium, Kafka, Flink,
  Kafka and ClickHouse.
- **Grafana is provisioned from files** (`infra/grafana/`): the plugin is installed at image
  build, and the data source and dashboard are loaded at start. It reads through a read-only
  ClickHouse user (`grafana`, `readonly = 2`). Anonymous users get Viewer access, because the
  port is bound to `127.0.0.1`; editing needs the admin login from `.env`.

**Fraud rules: complex event processing in Flink** (`infra/flink/sql/wallet_fraud_alerts.sql`):

| Rule | Pattern, per wallet, on event time | Typical fraud |
|---|---|---|
| `velocity_p2p` | 5 outgoing P2P transfers within 1 minute | account takeover, emptying a wallet fast |
| `topup_drain` | a top-up of at least 3,000,000 VND, then an outgoing P2P of at least 80% of it within 3 minutes | mule account: money in, money straight out |
| `failed_attempts` | 3 failed debits of at least 10,000,000 VND within 1 minute | probing how much a taken-over wallet will let out |

- **`MATCH_RECOGNIZE` on the analytics feed**, not on the CDC changelog: the feed is
  append-only (one row per completed transaction) and carries event time, which pattern
  matching needs. The watermark allows 5 s of reordering, and an idle-partition timeout keeps
  a quiet partition from holding every alert back.
- **Each transaction is seen from both wallets** (money out of the sender, into the receiver),
  so `topup_drain` can match an incoming top-up followed by an outgoing transfer.
- **Alerts are idempotent.** `alert_id` is a SHA-256 of rule, wallet and first transaction. A
  replay after a restart produces the same id, and ClickHouse (`wallet.fraud_alerts`, a
  `ReplacingMergeTree`) keeps one row. Grafana shows alerts per rule and the latest alerts with
  their detection delay.
- **Labelled ground truth.** The generator injects fraud scenarios between normal operations
  (`WALLET_FRAUD_SCENARIOS_PER_HOUR` in `.env`, 30 by default) and records each one in
  `fraud_scenarios`, a table outside the CDC publication, so the rules never see the labels.
  `wallet/evaluate_fraud.py` scores the alerts against it: recall, precision and delay per
  rule; `--since` limits it to scenarios after a rule change. A scenario cut short by a
  generator stop (no `completed_at`), or younger than 4 minutes, is left out with its alerts
  rather than counted as a miss or a false alarm.
- **Measured, then tuned.** The first `failed_attempts` counted failed debits of any amount.
  Over 133,000 normal transactions it raised 10 alerts on 9 wallets, none of them fraud: users
  of a near-empty wallet retrying a payment, which real users do too. The 10-million floor keeps
  the rule on attempts no ordinary payment comes near.
- **Alerts arrive about 7 s after the last transaction of the pattern**, and most of that is
  the 5-second watermark: `MATCH_RECOGNIZE` emits a match only once the watermark passes its
  last event. A shorter watermark would cut the delay but drop more late events.
- **What 100% precision means here:** the synthetic normal traffic never comes near the velocity
  or top-up thresholds. It shows the rules stay quiet on ordinary traffic and catch every
  injected pattern, not how they would score on real fraud.

**Daily reconciliation** (`jobs/reconciliation.py`, DAG `wallet_reconciliation`):

- Postgres is the source of truth. For one UTC day the job compares count and amount per
  transaction type and status: Postgres against Iceberg (all statuses) and against ClickHouse
  (`succeeded` and `failed`, the only states the feed carries).
- It checks the double-entry ledger in Postgres and in Iceberg: every transaction's lines sum
  to zero, and every succeeded transaction has lines.
- Every check is a row of `lake.wallet_ops.daily_reconciliation` (expected, actual, matched),
  rewritten for the day on each run, so a re-run is idempotent and the history is queryable.
- Any mismatch fails the task. Three retries, 10 minutes apart, give a lagging pipeline time to
  catch up before the run is marked failed. Trigger with `{"day": "YYYY-MM-DD"}` to check
  another day, or today so far.

**Failure drills** (`wallet/drills/failure_drills.py`, full write-up in
[benchmarks/streaming.md](benchmarks/streaming.md)). Six scripted drills each take one
component down for 60 s under traffic. They measure the recovery, then run the
reconciliation's 16 checks:

| Drill | Running again after | Then caught up: ClickHouse / Iceberg | Recovery | Reconciliation |
|---|---|---|---|---|
| Kafka broker (Redpanda) stopped | 4 s | 53 s / 3 s | Flink: 0 restarts | 16 of 16 equal |
| Source Postgres stopped | 4 s | 19 s / 20 s | Flink: 0 restarts | 16 of 16 equal |
| Kafka Connect killed (`kill -9`) | 22 s | 4 s / 11 s | Flink: 0 restarts | 16 of 16 equal |
| Flink TaskManager killed | 25 s | 3 s / 28 s | Flink: 15 restarts in place | 16 of 16 equal |
| Flink JobManager killed (no HA) | 39 s | 3 s / 28 s | Flink: 3 jobs lost, resubmitted from checkpoints | 16 of 16 equal |
| ClickHouse stopped | 4 s | 3 s / 3 s | Flink: 0 restarts | 16 of 16 equal |

The first run passed three drills out of six, and the fixes are the point of the exercise:

- **A silent CDC stall.** After Postgres restarted, the connector reported RUNNING for 25
  minutes while nothing moved, and the replication slot grew by 256 MB. A thread dump traced
  it to the Connect worker's reader of its offsets topic. Debezium now has a liveness probe
  (`infra/debezium/liveness.sh`): no heartbeat for 2 minutes while the connector says RUNNING
  restarts the worker, and a FAILED task is restarted. `max_slot_wal_keep_size` caps what a
  stalled slot can keep on the source database's disk.
- **Five minutes without CDC after a broker restart**, from Kafka Connect's rebalance delay
  (`scheduled.rebalance.max.delay.ms`); now 10 s for this single worker.
- **Jobs lost with the JobManager.** `flink-sql-submit` now resubmits them from their newest
  checkpoint. Along the way: checkpoint retention had never reached the jobs, because the SQL
  client builds their configuration itself. And one restored fraud-rule state crash-looped
  with a `NullPointerException`. A resumed job that keeps failing now has its checkpoint
  quarantined and restarts from its committed Kafka offsets.

**Load test** (`wallet/drills/load_test.py`). The rate goes up in steps, from 50 to 1,600
operations per second, each measured for 2 minutes:

| Committed per second | Latency to ClickHouse p50 / p95 | Peak Iceberg lag | Rows in ClickHouse |
|---|---|---|---|
| 50 | 1.1 s / 1.9 s | 30 s | 6,179 of 6,179 |
| 400 | 1.0 s / 1.6 s | 25 s | 52,682 of 52,682 |
| 800 | 1.1 s / 1.7 s | 29 s | 107,843 of 107,843 |
| 1,165 | 1.1 s / 1.6 s | 32 s | 156,632 of 156,632 |
| 1,367 (target 1,600: source limit) | 1.0 s / 1.6 s | 25 s | 191,434 of 191,434 |

- The pipeline kept up at every rate the source produced, about 7,000 change events a second
  at the top step, and latency did not grow with the rate.
- The source gave out first: the generator and Postgres committed 85% of the 1,600/s target,
  on about 10 of the laptop's 22 CPUs.
- The busiest pipeline services at the top step were Debezium (2.1 cores; a Postgres
  connector runs one task) and the Flink TaskManager (2.3 cores, three jobs at
  parallelism 1). The pipeline's own limit needs a faster source to find.

**Runbook: re-bootstrap CDC** (`wallet/runbooks/rebootstrap_cdc.sh`). It stops traffic and the
job, stops the connector, drops its offsets and replication slot, deletes the topics, the Flink
consumer group and `lake.wallet.*`, sets `REPLICA IDENTITY FULL`, then resumes. The result is a
new slot, a consistent snapshot and a fresh job. Used once here, after the first job run failed
on update events without a "before" image.

**Verified:**

| Check | Result |
|---|---|
| Kafka against Postgres | `ledger_entries`: 5,412 rows in Postgres, 5,412 messages in Kafka |
| Ledger invariants | 0 unbalanced transactions, 0 wallets whose balance differs from the ledger, in Postgres and in Iceberg |
| Iceberg against Postgres, traffic paused for two checkpoints | 9 of 9 checks equal: 87,392 transactions (82,538 succeeded, 4,854 failed), 165,076 ledger lines, total balance 13,530,230,000 VND, total succeeded amount 42,690,176,000 VND, no duplicate keys |
| Insert, update, delete of a merchant | Iceberg showed the row, then the new name (still 1 row), then 0 rows |
| Schema evolution under traffic (`wallet/drills/schema_evolution.sql`) | `ADD COLUMN channel`: registry moved to version 2 under BACKWARD compatibility, connector kept running. `channel` is part of the base schema now, so the drill adds `device_type` |
| `kill -9` of Kafka Connect for 60 s under traffic | No loss: 11,846 ledger rows in Postgres = 11,846 distinct keys in Kafka. 100 events were replayed (at-least-once). The replication slot held 2.4 MB of WAL meanwhile and caught up |
| `kill -9` of the Flink TaskManager under traffic | Job restored from checkpoint 14; afterwards 9 of 9 checks still equal (93,745 transactions, 177,612 ledger lines, 0 duplicate keys) |
| ClickHouse against Postgres, traffic paused | 4 of 4 equal: 122,080 completed transactions (116,847 succeeded, 5,233 failed), succeeded amount 60,039,166,000 VND; 0 parse errors |
| End-to-end latency, Postgres commit to ClickHouse row, about 19 transactions/s | p50 1.12 s, p95 1.93 s, p99 2.21 s, max 2.67 s (3,467 transactions) |
| Grafana | Data source healthy; all 13 dashboard queries run without errors |
| Fraud rules against 21 injected scenarios (60 per hour, 20 minutes, after the `failed_attempts` change) | Recall 100% and precision 100% for every rule (9 `velocity_p2p`, 9 `topup_drain`, 3 `failed_attempts`); detection delay p50 6.6 to 7.1 s, max 7.8 s, from the Postgres commit to the alert row in ClickHouse |
| Reconciliation DAG, traffic paused | 16 of 16 checks equal for 2026-12-03 so far (141,959 transactions); ledger invariants hold in Postgres and Iceberg |
| Reconciliation drill: Iceberg job cancelled for 60 s under traffic | The run failed with 6 of 16 checks different, all of them Iceberg, together exactly the 1,202 transactions written meanwhile; ClickHouse still equal. After resubmitting, the job resumed from its committed offsets, and the next run had 16 of 16 equal (143,161 transactions) |

Run it (the stream services need about 7 GB of RAM; stop the batch services if memory is tight):

```bash
docker compose stop spark airflow-apiserver airflow-scheduler airflow-dag-processor
docker compose --profile stream build
docker compose --profile stream up -d wallet-db redpanda redpanda-console debezium \
  wallet-cdc-init wallet-generator flink-jobmanager flink-taskmanager flink-sql-submit \
  clickhouse grafana
docker compose --profile stream logs -f flink-sql-submit   # "submitted wallet-..." per job
# after 20 minutes or more of traffic: recall, precision and detection delay per fraud rule
docker compose --profile stream run --rm wallet-fraud-eval
# from the repository root, Python 3.11+ (standard library only): the six failure drills
# (both profiles up: the checks run in Airflow's image; about 25 minutes in all) and the
# stepped load test
python -m wallet.drills.failure_drills
python -m wallet.drills.load_test --rates 50,100,200,400,800,1200,1600
```

Flink's web UI is at http://localhost:8082; the dashboard is at http://localhost:3000. The
reconciliation DAG needs Airflow as well, so run both profiles (`COMPOSE_PROFILES=batch,stream`)
on a machine with enough memory.

## Observability, lineage and data contracts

Full write-up: [docs/observability.md](docs/observability.md). Runbooks:
[docs/runbooks.md](docs/runbooks.md). Contracts: [contracts/README.md](contracts/README.md).

```bash
docker compose --profile stream --profile obs --profile lineage up -d
```

- **SLIs measured on the data.** Every component reported healthy through the CDC stall the
  drills found, so a small exporter (`observability/exporter.py`) queries the stores
  themselves: lag of each sink behind Postgres, latency from the Postgres commit to the
  ClickHouse row, rejected messages, Iceberg table health, contract results. Component
  metrics (Postgres replication slot, Redpanda, Debezium over JMX, Flink, ClickHouse) explain
  the cause.
- **SLOs and alerts.** Freshness under 60 s for ClickHouse and 5 minutes for Iceberg, 99% of
  transactions within 5 s, with multi-window burn-rate alerts. Symptoms page, causes open
  tickets, and Alertmanager inhibits the downstream symptom while its cause already pages.
  23 alerts, each with promtool unit tests and a runbook section.
- **Alerting drills** (`wallet/drills/alert_drills.py`) break one thing under traffic and time
  how long until the right alert fires, and whether anything else pages:

  | Drill, under traffic | Expected alert after | Pages | Also seen |
  |---|---|---|---|
  | Debezium frozen (`docker pause`) | 213 s | 1, `DebeziumConnectorDown` | sink lag, inhibited; inactive slot, ticket |
  | ClickHouse stopped | 150 s | 1, `ClickHouseDown` | unreadable ClickHouse probe, inhibited |
  | Bad row: failed transfer without a reason | 150 s | none, `DataContractViolated` is a ticket | on `source` and on `lake` |

  They found a ClickHouse outage paging twice (now inhibited), a latency SLI that stopped
  counting late transactions during an outage (now counted on arrival), and that drills
  spend the error budget like incidents
  ([details](docs/observability.md#alerting-drills-time-to-detect)).

- **Lineage.** Airflow (OpenLineage provider) and dbt (`dbt-ol`) report every run to Marquez;
  the streaming jobs, which have no runs, are declared in `lineage/streaming.yml` and tested
  against their SQL and config. One graph runs from GH Archive files to gold tables, and from
  the wallet database through Kafka and Flink to Iceberg, ClickHouse and the reconciliation.
- **Data contracts** (ODCS v3.2, datacontract-cli) for the wallet transactions and the
  analytics feed, checked in CI (schema, breaking changes need a major version), against the
  Flink and ClickHouse DDL, and hourly against Postgres, Trino and ClickHouse. The first
  contract found a column the pipeline reads that the repository's schema did not create.
- **Found along the way:** the streaming Iceberg tables kept 3 to 30 times more metadata
  than data, because every 30-second commit left a metadata.json listing every snapshot. They
  now delete old metadata files and keep 6 hours of snapshots, expired hourly.

![Platform health dashboard](docs/images/platform-health-dashboard.png)

## Kubernetes

Full write-up: [docs/kubernetes.md](docs/kubernetes.md). The GH Archive pipeline runs
unchanged on a local [kind](https://kind.sigs.k8s.io/) cluster, on the same host ports:

```bash
docker compose stop   # same ports, and the memory is needed
k8s/up.sh             # Terraform: cluster, then secrets, manifests, charts; safe to run again
k8s/smoke.sh          # platform_smoke_test: a pod per task, the Spark write on executor pods
k8s/down.sh           # delete the cluster and its data
```

- **Runs end to end**: three hours of 2024 data (640,000 events) went from download to gold in
  about four minutes, with each task in its own pod; bronze, silver and gold agree on all
  2.8 million events loaded. A kind cluster runs the smoke test in CI.
- **Official charts where they exist**: Airflow (`apache-airflow/airflow`) with the
  KubernetesExecutor, and Trino (`trino/trino`) with a coordinator and a worker. Storage, the
  Iceberg catalog, Spark Connect and Airflow's database are plain manifests (Kustomize).
- **Same names as Compose**, so the DAGs, jobs and dbt project run on both without a change;
  `tests/test_k8s.py` keeps names, ports, image versions and Spark settings in step.
- **Spark executors are pods**, started by the Spark Connect server when a query needs them
  and stopped after a minute idle.
- **The code is in the image**, tagged with a hash of the code; task logs go to object
  storage, because each task's pod is deleted when it ends.
- **Found along the way:** Trino's worker was OOMKilled during dbt builds with the heap at
  80% of its pod, as on Compose: the JVM needs about 1.5 GB outside the heap. It now runs at
  60%.

### Terraform

Full write-up: [docs/terraform.md](docs/terraform.md). `k8s/up.sh` applies two Terraform
configurations: `terraform/cluster` (the kind cluster, from `k8s/kind-cluster.yaml`), then
`terraform/platform` (secrets, the `k8s/base` manifests with server-side apply, and the two
Helm charts), building and loading the images in between.

- **Two configurations**: providers cannot be configured from a cluster created in the same
  run, and the cluster (rarely changed, data lost when replaced) has a different lifecycle
  from what runs in it. `up.sh` refuses a plan that would replace the cluster.
- **No secret in a plan or in the state**: secrets from `.env` are ephemeral variables, passed
  only to write-only arguments; generated keys come from ephemeral `random_bytes`. Checked
  after a real apply: none of the seven values is in any state or plan file.
- **Hand edits show up and are undone**: `k8s/base` goes through server-side apply, with
  drift found by a dry run. The first provider tried (kbst/kustomization) missed a hand edit
  entirely, so it was replaced.
- **Tested without a cluster**: `terraform test` with mocked providers (for example, every
  host port stays on 127.0.0.1), tflint, and `tests/test_terraform.py`, which checks that
  Terraform creates every secret the manifests and charts read. Providers are pinned and
  locked for Linux, Windows and macOS.

## Profiles

`COMPOSE_PROFILES` in `.env` decides which optional services start:

- Empty: only the core services (storage, catalog and Trino).
- `batch`: core plus Spark and Airflow. This is the default.
- `stream`: the e-wallet services (Postgres, Redpanda, Console, Debezium, generator, Flink,
  ClickHouse, Grafana). Use `COMPOSE_PROFILES=batch,stream` to run both projects.
- `obs`: Prometheus, Alertmanager, the exporters and Grafana, for metrics and alerts on the
  others.
- `lineage`: Marquez, its database and UI, and `lineage-init`. Airflow and dbt send their
  lineage there whenever it runs; without it they log a warning and carry on.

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
- **Streaming lineage as code.** Flink and Debezium run continuously and have no runs for
  OpenLineage to report, so their lineage is a YAML file, checked against the SQL and the
  connector config by tests, instead of a plugin per engine.
- **Contracts in ODCS, tested where the data lives.** The Open Data Contract Standard keeps
  the contracts tool-neutral; datacontract-cli runs them in CI and against Postgres, Trino
  and ClickHouse every hour.
- **KubernetesExecutor on Kubernetes.** A pod per task isolates memory and failures and
  leaves nothing idle between runs, at the cost of 10 to 30 seconds of pod startup per task:
  a good trade for hourly batches, a poor one for many tasks of a few seconds.
- **Secrets out of Terraform's state.** Ephemeral variables and write-only arguments
  (Terraform 1.11) keep every secret out of plans and state files. The price is that
  Terraform cannot detect a secret changed by hand in the cluster.

## Repository layout

```text
airflow/dags/        DAGs
jobs/                Spark job code (runs through Spark Connect), wallet reconciliation
infra/spark/         Spark image and spark-defaults.conf
infra/trino/         Trino catalog config
infra/airflow/       Airflow image, extra Python packages and a dbt virtualenv
dbt/                 dbt project: silver and gold models, tests
benchmarks/          batch query benchmarks; streaming failure drills and load test (streaming.md)
wallet/              e-wallet schema, traffic generator with fraud scenarios, fraud evaluation,
                     Debezium connector config
wallet/drills/       failure drills, alerting drills, the stepped load test (run from the host),
                     schema evolution SQL
infra/debezium/      Kafka Connect image: Debezium, the Confluent Avro converter, liveness probe
infra/flink/         Flink image (Kafka, Avro-Confluent, Iceberg jars), job SQL, a script that
                     submits the jobs and resubmits lost ones from their checkpoints
infra/clickhouse/    ClickHouse schema: Kafka engine, materialized views, read-only user
infra/grafana/       Grafana image with the ClickHouse plugin, provisioning, dashboard JSON
infra/prometheus/    scrape config, recording and alert rules, promtool unit tests
infra/alertmanager/  routing (page or ticket) and inhibition
infra/marquez/       Marquez config
observability/       data exporter: freshness, latency, Iceberg tables, contract results
lineage/             streaming lineage as code (streaming.yml) and the script that sends it
contracts/           data contracts (ODCS) and the breaking-change check
k8s/                 Kubernetes: kind cluster config, up/smoke/down scripts
terraform/cluster/   Terraform: the kind cluster
terraform/platform/  Terraform: secrets, k8s/base (server-side apply), the Airflow and Trino charts
k8s/base/            Kustomize manifests: RustFS, bucket Job, Iceberg REST, Spark Connect and its
                     RBAC, Airflow's Postgres
k8s/helm/            values for the official Airflow and Trino charts
k8s/images/          Airflow image with the DAGs, jobs, dbt project and contracts baked in
docs/                observability, lineage and contracts (observability.md); runbooks.md;
                     the batch lakehouse on Kubernetes (kubernetes.md) and its Terraform
                     (terraform.md)
docs/images/         screenshots used in this README and the docs
tests/               unit tests and DAG integrity tests (run in CI)
.github/workflows/   CI: ruff, compose validation, dbt parse, tests, promtool and amtool,
                     data contracts, Terraform (fmt, validate, tflint, test), a kind
                     cluster with the smoke test
```

## Troubleshooting

- **A service keeps restarting.** Read its logs with `docker compose logs -f <service>`.
- **A port is already in use.** Change the host port in `docker-compose.yml`: the middle number
  in `127.0.0.1:HOST:CONTAINER`.
- **The Spark build fails with "HADOOP_VERSION ... does not match".** The Spark base image
  changed. Update `HADOOP_VERSION` and `AWS_SDK_VERSION` in `infra/spark/Dockerfile`.
- **Start from scratch.** `docker compose down -v` deletes every volume, and with them all data.
- **Creating the kind cluster fails with "port is already allocated".** The Compose stack
  still holds the ports: `docker compose stop`, then run `k8s/up.sh` again.
- **Creating the kind cluster fails because it already exists.** A cluster made outside
  Terraform (for example by an older `k8s/up.sh`) is not in its state: delete it with
  `kind delete cluster --name lakehouse`, then run `k8s/up.sh`.
- **A pod on Kubernetes is not starting.** `kubectl -n lakehouse describe pod <pod>` shows why
  (image, memory, volume); `kubectl -n lakehouse logs <pod>` shows its log.

## Roadmap

- [x] Base environment running locally, smoke test green
- [x] Ingest GitHub Archive hourly files into `raw`, then the bronze layer
- [x] Silver and gold layers with dbt, SCD Type 2 and data tests
- [x] Backfill, compaction and benchmarks
- [x] E-wallet source system and CDC: Postgres, Debezium, Kafka (Redpanda), Avro, schema registry
- [x] Flink: CDC to Iceberg (upserts and deletes, PII masked, exactly-once commits)
- [x] Real-time payment volume to ClickHouse and Grafana (p95 about 2 s end to end)
- [x] Fraud rules and daily ledger reconciliation
- [x] Failure drills and load test for the streaming path
- [x] Observability (data SLIs, SLO burn-rate alerts, runbooks, alerting drills), lineage
  (OpenLineage, Marquez) and data contracts (ODCS)
- [x] Kubernetes: the batch lakehouse on kind with the official Airflow and Trino charts,
  the KubernetesExecutor and Spark executors as pods
- [x] Terraform: the cluster and everything in it, secrets kept out of the state, tested with
  mocked providers in CI
