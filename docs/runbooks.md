# Runbooks

One section per alert in `infra/prometheus/rules/`; each alert's `runbook_url` links here.
Pages (`severity: page`) mean data is late, wrong or about to be lost; tickets can wait for
working hours. Commands run from the repository root. Dashboards: Grafana
[Platform health](http://localhost:3000/d/platform-health) and Alertmanager
(http://localhost:9093).

Shortcuts used below:

```powershell
docker compose --profile stream --profile obs ps          # what runs, what is unhealthy
curl.exe -s localhost:8083/connectors/wallet-cdc/status   # Debezium connector and task
curl.exe -s localhost:8082/jobs/overview                  # Flink jobs
docker compose logs --since 15m <service>
```

Alertmanager inhibits a downstream symptom while its cause already pages (for example a
stopped Debezium inhibits the sink lag it causes), so start with the alert that is not
inhibited.

---

## WalletSinkLagging

**Meaning.** A sink trails Postgres: ClickHouse by more than 60 s for 2 minutes, or
Iceberg by more than 5 minutes for 5 minutes (normal: about 2 s and 40 s). The `sink`
label says which.

**Impact.** Dashboards and fraud analytics show stale data (ClickHouse); the lake mirror
and the daily reconciliation fall behind (Iceberg).

**Diagnose.** Follow the chain on the platform dashboard, CDC row first:
1. Debezium writes per second against Postgres commits. Zero writes while Postgres commits
   means CDC is stuck: see [WalletCdcStalled](#walletcdcstalled).
2. Consumer lag per group: `clickhouse-wallet` growing means ClickHouse does not consume;
   `flink-wallet-analytics` or `flink-wallet-iceberg` growing means a Flink job is behind.
3. Flink back pressure and checkpoint duration: a slow sink holds the whole job.

**Fix.** Restart the component that stopped (`docker compose restart <service>`); Flink
jobs that disappeared are resubmitted by `flink-sql-submit` from their newest checkpoint.
Nothing is lost while a sink is behind: Kafka keeps the data, and every sink resumes from
its committed offsets. Watch the lag fall back on the dashboard.

## WalletSinkUnreadable

**Meaning.** The data exporter has failed to query a store (`probe` label) for 5 minutes,
so its freshness is unknown and the lag alerts cannot fire for it.

**Diagnose.** `docker compose logs --since 10m data-exporter` shows the error. A store that
is down has its own alert: ClickHouseDown inhibits this one for `clickhouse`; for `iceberg`
check Trino and the REST catalog. Credentials or a changed table show up as an SQL error.

**Fix.** Bring the store back, or fix the query in `observability/exporter.py`.

## WalletLatencySloBurn

**Meaning.** More than 1% of transactions take over 5 s from the Postgres commit to
ClickHouse, fast enough to spend the 30-day error budget early: 14.4 times the budget over
an hour (page) or 6 times over 6 hours (ticket).

**Diagnose.** The latency panel on the dashboard: p50 rising with p99 means the whole
pipeline is slow (Flink back pressure, CPU on the laptop); p99 alone means bursts. Look at
consumer lag of `flink-wallet-analytics` and `clickhouse-wallet`, and the ClickHouse
insert rate. A load test or a backfill running at the same time is a usual cause.

**Fix.** Remove the extra load, or give the slow component resources (Flink TaskManager
slots, ClickHouse `kafka_num_consumers`). The ticket version is a trend: plan capacity.

**Right after an outage.** An outage's backlog counts as late when it arrives, so this can
page minutes after the outage itself was fixed (the alerting drills did). If the cause is
fixed and the 5-minute ratio is back at zero, the page resolves by itself within 5
minutes; note the budget the incident spent in its write-up.

## WalletCdcStalled

**Meaning.** Postgres keeps committing, but Debezium has read nothing for 2 minutes and the
liveness probe's restart did not help. The connector may still report RUNNING: this is the
failure the drills found (`benchmarks/streaming.md`).

**Impact.** No change reaches Kafka; every sink falls behind. The replication slot holds
WAL on the source database meanwhile (see
[ReplicationSlotNearInvalidation](#replicationslotnearinvalidation)).

**Diagnose.** `curl.exe -s localhost:8083/connectors/wallet-cdc/status`, then
`docker compose logs --since 15m debezium`. On the database:
`SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) FROM pg_replication_slots;`

**Fix.** `docker compose restart debezium`. If the task is FAILED:
`curl.exe -X POST "localhost:8083/connectors/wallet-cdc/restart?includeTasks=true&onlyFailed=true"`.
If the slot is gone or invalidated, re-bootstrap: `wallet/runbooks/rebootstrap_cdc.sh`.

## DebeziumConnectorDown

**Meaning.** The connector has no running task, or Prometheus cannot reach the Connect
worker for 3 minutes (crashed, or frozen).

**Fix.** As for [WalletCdcStalled](#walletcdcstalled). After a restart the connector
resumes from its stored offsets: no change is lost as long as the replication slot holds.

## ReplicationSlotNearInvalidation

**Meaning.** The slot `wallet_cdc` can hold less than 1 GiB more WAL before Postgres
invalidates it (`max_slot_wal_keep_size = 4GB`). Usually the consequence of a CDC outage.

**Impact.** Once invalidated, CDC cannot resume: the streams must be rebuilt from a new
snapshot.

**Fix.** Get Debezium reading again now (see [WalletCdcStalled](#walletcdcstalled)); the
slot drains as soon as it confirms progress. If Debezium cannot come back in time and the
source database itself is at risk (disk), dropping the slot is the last resort, followed by
`wallet/runbooks/rebootstrap_cdc.sh`.

## ReplicationSlotLagHigh

**Meaning.** The slot holds over 512 MiB of WAL Debezium has not confirmed, for 10 minutes:
CDC is slow or a long transaction is open.

**Diagnose.** Debezium writes per second against Postgres commits;
`SELECT pid, now() - xact_start, state, query FROM pg_stat_activity WHERE xact_start IS NOT NULL ORDER BY 2 DESC;`
for long transactions.

## ReplicationSlotInactive

**Meaning.** No consumer is attached to the slot for 5 minutes: Debezium is stopped or
cannot connect. WAL accumulates until the slot is consumed or invalidated.

**Fix.** Start Debezium; check its logs for authentication or network errors.

## RedpandaDown

**Meaning.** Prometheus cannot reach the Kafka broker for a minute.

**Impact.** Debezium, Flink and ClickHouse all stop moving data; producers buffer and
retry. Sink lag alerts are inhibited while this fires.

**Fix.** `docker compose up -d redpanda`, then check `docker compose logs redpanda` for
disk or memory. Every client resumes from its committed offsets; the broker drill in
`benchmarks/streaming.md` measured the recovery.

## ClickHouseDown

**Meaning.** Prometheus cannot reach ClickHouse for 2 minutes.

**Impact.** Dashboards are down; the analytics feed waits in Kafka and nothing is lost.
WalletSinkUnreadable for ClickHouse is inhibited while this fires.

**Fix.** `docker compose up -d clickhouse` and check its logs (memory limit, disk). The
Kafka engine tables resume from the `clickhouse-wallet` group's committed offsets.

## FlinkJobNotRunning

**Meaning.** Fewer than the three wallet jobs run for 3 minutes, or the JobManager is
unreachable. The watcher (`flink-sql-submit`) resubmits a lost job within a minute, so this
fires when the watcher could not.

**Diagnose.** `curl.exe -s localhost:8082/jobs/overview`;
`docker compose logs --since 15m flink-sql-submit flink-jobmanager`. A job the watcher
quarantined has its checkpoint under `/opt/flink/checkpoints/_quarantine/` and was started
from its committed Kafka offsets.

**Fix.** `docker compose up -d flink-sql-submit` if the watcher stopped; an SQL error in
`infra/flink/sql/` shows in its log.

## FlinkJobRestarting

**Meaning.** A job restarted at least 3 times in 10 minutes: it fails while processing,
typically on a checkpoint it cannot restore or a record it cannot handle.

**Diagnose.** The exception: Flink UI (http://localhost:8082) > job > Exceptions, or
`docker compose logs --since 15m flink-taskmanager`.

**Fix.** A restored state that crash-loops (the fraud job's CEP state did, see
`benchmarks/streaming.md`): stop the watcher, cancel the job, move its newest checkpoint
aside, start the watcher; the job starts from its committed offsets. A bad record: fix the
SQL or the producer.

## FlinkCheckpointsFailing

**Meaning.** A job failed checkpoints in the last 15 minutes. No checkpoint means no
Iceberg commit and a longer replay after the next failure.

**Diagnose.** Flink UI > job > Checkpoints: a timeout points at back pressure; an error
points at storage (`flink-checkpoints` volume) or the Iceberg catalog.

## FraudDetectionLagging

**Meaning.** The fraud job is over 20,000 transactions behind the analytics feed for 10
minutes. Fraud alerts come late, while the money already moved.

**Fix.** Check the job's back pressure and restarts; see
[FlinkJobRestarting](#flinkjobrestarting).

## WalletFeedRejectingMessages

**Meaning.** ClickHouse could not parse messages from a topic in the last 15 minutes: the
producer broke the topic's contract (`contracts/wallet_analytics_feed.odcs.yaml`).

**Diagnose.** The messages and errors are kept:
`SELECT topic, error, raw_message FROM wallet.transactions_errors ORDER BY seen_at DESC LIMIT 10`
(ClickHouse, http://localhost:8123/play).

**Fix.** Fix the producer, then replay the kept messages into the topic if they are needed.

## GhArchiveBronzeStale

**Meaning.** No GH Archive hour has reached `lake.bronze.gh_events` for 3 hours.

**Diagnose.** The `gharchive_ingest` DAG in Airflow (http://localhost:8080): paused,
failing, or GH Archive late. The load task needs Spark (`docker compose --profile batch up -d spark`).

**Fix.** Re-run failed hours:
`airflow backfill create --dag-id gharchive_ingest --from-date ... --to-date ... --reprocess-behavior failed`.

## GhArchiveGoldStale

**Meaning.** Bronze is fresh but gold has not been rebuilt for 4 hours: the dbt build
(`gharchive_transform`) fails or did not run.

**Fix.** The failed dbt test or model is in the `build` task's log. Fix it; the next
bronze update triggers the DAG again.

## IcebergCompactionOverdue

**Meaning.** A table has over 6,000 delete files. Upsert tables written by Flink add two
per commit until compaction; every read merges them.

**Fix.** Run the `lakehouse_maintenance` DAG (compaction, snapshot expiry, orphan files).
A streaming table adds up to 5,760 delete files a day at full rate, so a single missed
nightly run is enough to fire this; if it fires after a run that succeeded, nightly is too
sparse for the commit rate and the streaming tables need compaction more often.

## IcebergTooManySnapshots

**Meaning.** A table keeps over 2,000 snapshots: expiry is not keeping up. Normal is at
most about 840 for a streaming table (`lake.wallet.*` commits every 30 s and keeps 6 hours)
and a few hundred for a batch table (7 days). Every commit rewrites the table's
metadata.json with all the snapshots it keeps, so commits and query planning slow down.

**Diagnose.** The `iceberg_snapshot_expiry` DAG (hourly, streaming tables) and
`lakehouse_maintenance` (nightly, all tables) in Airflow: paused, or failing. (A task that
logs `no Flink commit in 6h; expiry waits` skipped a table on purpose: its Flink job has
stopped writing, and expiring now could make the restored job commit its last checkpoint
twice, see `jobs/maintenance.py`. That table gains no snapshots meanwhile; the job is the
problem, see [FlinkJobNotRunning](#flinkjobnotrunning).)

**Fix.** Fix and re-run the failed DAG. To expire a streaming table by hand, for example
when its Flink job is gone for good and will start from Kafka offsets, not a checkpoint:

```sql
SET SESSION lake.expire_snapshots_min_retention = '6h';
ALTER TABLE lake.wallet.<table> EXECUTE expire_snapshots(retention_threshold => '6h');
```

## DataContractViolated

**Meaning.** The latest hourly test of a data contract has failed checks on a server.
The data no longer keeps a promise consumers rely on.

**Diagnose.** Which checks, and why:

```sql
SELECT check_name, field, reason FROM lake.platform.data_contract_checks
WHERE contract_id = '<contract>' AND server = '<server>' AND result <> 'passed'
  AND run_started_at > current_timestamp - INTERVAL '2' HOUR;
```

A failure on `source` is the producer's (the wallet application); on `lake` or
`analytics` only, the pipeline changed the data on the way.

**Fix.** Fix the data at its origin. If the contract itself is wrong, change it under its
versioning rules (`contracts/README.md`). The alert resolves after the next passing run
(trigger `data_contracts` in Airflow to check sooner).

## DataContractNotTested

**Meaning.** A contract has not been tested on a server for 3 hours: the `data_contracts`
DAG is paused or failing before it can write results.

**Fix.** Unpause or fix the DAG; a failure to reach a store shows in the task log.

## TargetDown

**Meaning.** Prometheus cannot scrape a target that was up in the last 6 hours (a stopped
profile does not count).

**Fix.** `docker compose ps` for the service; an exporter that crashed restarts with
`docker compose up -d <service>`.

## DataProbeFailing

**Meaning.** A data exporter probe other than the sink freshness probes has failed for 10
minutes (latency, Iceberg metadata, rejected messages, contracts).

**Fix.** `docker compose logs --since 15m data-exporter` names the failing query.
