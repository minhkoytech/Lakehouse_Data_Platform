# Streaming: e-wallet change data capture

A simulated e-wallet writes to Postgres. Debezium captures every row change from the
write-ahead log and publishes it to Kafka topics as Avro, with schemas in a registry. Three
Flink jobs consume them:

- one mirrors the topics into Iceberg tables `lake.wallet.*`, which Trino queries next to the
  GitHub lakehouse;
- one feeds completed transactions to ClickHouse, behind a live Grafana dashboard;
- one runs fraud rules on that feed and raises alerts within seconds.

An Airflow DAG reconciles Postgres against Iceberg and ClickHouse every day.

![Real-time payments dashboard](images/wallet-realtime-dashboard.png)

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

## Source system

It behaves like a wallet backend (`wallet/`):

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

## CDC choices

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

## Flink: CDC into Iceberg

The job is `infra/flink/sql/wallet_to_iceberg.sql`.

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

## Real-time analytics: ClickHouse and Grafana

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

## Fraud rules: complex event processing in Flink

The job is `infra/flink/sql/wallet_fraud_alerts.sql`.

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

## Daily reconciliation

The job is `jobs/reconciliation.py`, run by the DAG `wallet_reconciliation`.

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

## Failure drills

`wallet/drills/failure_drills.py`, with the full write-up in
[benchmarks/streaming.md](../benchmarks/streaming.md). Six scripted drills each take one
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

## Load test

With `wallet/drills/load_test.py`, the rate goes up in steps, from 50 to 1,600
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

## Runbook: re-bootstrap CDC

`wallet/runbooks/rebootstrap_cdc.sh` stops traffic and the
job, stops the connector, drops its offsets and replication slot, deletes the topics, the Flink
consumer group and `lake.wallet.*`, sets `REPLICA IDENTITY FULL`, then resumes. The result is a
new slot, a consistent snapshot and a fresh job. Used once here, after the first job run failed
on update events without a "before" image.

## Verified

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

## Run it

The stream services need about 7 GB of RAM; stop the batch services if memory is tight:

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
