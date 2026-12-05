# Streaming path: failure drills and load test

Setup: one laptop (Core Ultra 7 155H, 32 GB RAM), Docker Desktop with 22 CPUs and 15.4 GB for
the stack, both profiles up. Postgres 16, one Redpanda v26.2.7 broker (`dev-container` mode),
one Kafka Connect worker with Debezium 3.7.1, a Flink 1.20 session cluster (one JobManager
without high availability, one TaskManager, parallelism 1), ClickHouse 26.8.

## Failure drills

`python -m wallet.drills.failure_drills` breaks one component at a time while the generator
keeps writing (about 20 operations per second), brings it back after 60 s and measures:

- how far ClickHouse and Iceberg fell behind Postgres, and how long they took to come back
  within their normal lag (10 s for ClickHouse; 60 s for Iceberg, which commits every 30 s);
- what Flink did: restarted the jobs in place, or lost them and had them resubmitted;
- whether anything was lost or duplicated: traffic pauses, both sinks drain, and the 16 checks
  of the daily reconciliation run for the day (count and amount per type and status, Postgres
  against Iceberg and ClickHouse, plus the ledger invariants).

Before each drill the pipeline has to be running and caught up, not only report RUNNING.

| Drill | Down | Running again after | Then caught up: ClickHouse / Iceberg | Peak lag ClickHouse / Iceberg | Recovery | Reconciliation |
|---|---|---|---|---|---|---|
| `kafka-broker-down` | 60 s | 4 s | 53 s / 3 s | 122 s / 89 s | Flink: 0 restarts in place | 16 of 16 equal |
| `source-db-down` | 60 s | 4 s | 19 s / 20 s | 88 s / 107 s | Flink: 0 restarts in place | 16 of 16 equal |
| `kafka-connect-kill` | 60 s | 22 s | 4 s / 11 s | 69 s / 99 s | Flink: 0 restarts in place | 16 of 16 equal |
| `flink-taskmanager-kill` | 60 s | 25 s | 3 s / 28 s | 69 s / 136 s | Flink: 15 restarts in place | 16 of 16 equal |
| `flink-jobmanager-kill` | 60 s | 39 s | 3 s / 28 s | 29 s / 194 s | Flink: 3 lost, resubmitted from checkpoints | 16 of 16 equal |
| `clickhouse-down` | 60 s | 4 s | 3 s / 3 s | 4 s / 30 s | Flink: 0 restarts in place | 16 of 16 equal |

How to read it:

- **Nothing was lost or duplicated in any drill.** Each reconciliation compared every
  transaction of the day so far: count and amount per type and status, in both sinks.
- **A kill -9 loses nothing either.** Kafka Connect replays the events it had not
  committed (at-least-once), and the upsert sinks absorb the replay. Flink rolls back to its
  last checkpoint; the Iceberg commit belongs to the same checkpoint, so the result is
  exactly-once.
- **The JobManager drill loses every job**, and the watcher has to resubmit them. Its
  ClickHouse lag stayed low because a TaskManager keeps running its tasks until its
  heartbeat to the dead JobManager times out, 50 s by default.
- **The ClickHouse peak in `clickhouse-down` is only what could be measured.** Its lag cannot
  be read while it is down. Its Kafka engine read the backlog 3 s after it came back.
- **Iceberg peaks include up to 30 s of normal lag**, because Iceberg commits once per
  checkpoint (every 30 s).

## What the drills found

The first run passed three drills out of six. Each failure led to a fix, and the table above
is the run after the fixes.

**1. CDC stopped without any error after Postgres restarted.** In `source-db-down`, the
connector and its task said RUNNING for 25 minutes while not one change reached Kafka. The
replication slot held 256 MB of WAL and both sinks fell 1,469 s behind. The reconciliation
afterwards had 12 of 16 checks wrong.

- A thread dump showed the task blocked in `OffsetStorageReaderImpl.offsets`. When Debezium
  restarts streaming after a lost connection, it re-reads its committed offset first.
- That read waits for the worker's reader of `_connect_offsets` to reach the end of the
  topic, and the reader was spinning: 633 s of CPU. With debug logging, its consumer asked
  for offset 273 of partition 9 about 143 times a second and got nothing back, while the
  high watermark was 274 and `rpk` read that record without trouble.
- Offset 273 was the first offset commit after the Redpanda restart of the drill before.
  So the reader stopped receiving records after the broker restart, and nothing noticed
  until the task needed it.
- Not reproduced: a plain Java consumer across a broker restart (compacted or not, write
  caching on or off) and a second broker restart under Connect both read the new records.

The fix does not depend on the root cause: a stall like this has to be caught whatever
causes it.

- `infra/debezium/liveness.sh` runs as Debezium's healthcheck and doubles as a liveness
  probe. When the connector says RUNNING but no heartbeat has been written for 2 minutes
  (Debezium writes one every 10 s, even with no changes), it stops the worker and Docker
  starts it again. It also restarts a FAILED task, which Kafka Connect never does by itself.
  Forced on a healthy worker, the worker stopped in 3 s, was back in 20 s, and the sinks
  caught up.
- `max_slot_wal_keep_size=4GB` on the source database caps the WAL a stalled slot can hold.
  Past it, the slot is invalidated and CDC needs a new snapshot. That is a better outcome
  than filling the disk of the database the wallet runs on.
- Before each drill, the script now waits for fresh data, not for RUNNING states. RUNNING is
  what the stalled connector reported.

**2. Kafka Connect waited 5 minutes before running its task again.** In `kafka-broker-down`,
the worker was back 4 s after the broker, but ClickHouse caught up only after 322 s. The
worker rejoined its group at 02:50:13 and started the task at 02:55:13. Connect treated the
task of its earlier membership as lost and held it for `scheduled.rebalance.max.delay.ms`.
The default of 5 minutes lets a restarting worker in a multi-worker cluster reclaim its own
tasks; with one worker it only meant 5 minutes without CDC. It is now 10 s.

**3. A job that has to be resubmitted must resume from the right checkpoint, or fall back
safely.** The session cluster has no high availability, so killing the JobManager loses
every job. `flink-sql-submit` now keeps watching, and resubmits a lost job from its newest
retained checkpoint. Getting that right took three more fixes:

- **Retention never applied.** The cluster's `RETAIN_ON_CANCELLATION` reached no job,
  because the SQL client builds a job's configuration from its own config file. Every
  cancel deleted the job's checkpoints, and "the newest checkpoint" then meant one from an
  older run, which would have rewound the job. The setting now sits in the client
  configuration, and the watcher deletes an earlier run's checkpoints once the new run has
  one of its own.
- **One resume crash-looped.** The fraud job restored pattern state that referred to an
  event the state no longer held. It threw a `NullPointerException` in
  `SharedBufferAccessor.materializeMatch` on each of its 16 restarts, so no fraud alert came
  out while everything else had recovered. That checkpoint came from a run that had itself
  resumed from a 2-day-old checkpoint and replayed two days of the feed. Resumes from fresh
  checkpoints worked in the drills, also after a TaskManager kill; but on 2026-12-05 a
  resume from a checkpoint taken minutes earlier (chk-605) crash-looped too, with an
  `IllegalStateException` in `NFA.extractCurrentMatches` before the same
  `NullPointerException`. So the age of the checkpoint is not the cause; the root cause
  in Flink's CEP state is still open.

  The watcher now treats a resumed job that restarts 10 times without completing a
  checkpoint as stuck. It cancels the job, moves that checkpoint to `_quarantine/` and starts
  the job from its committed Kafka offsets. Tested with the bad checkpoint: it was
  quarantined after 10 restarts, and the job ran again; the chk-605 loop ended the same
  way. Fraud alerts are idempotent, so starting from the committed offsets duplicates
  nothing; it can only miss patterns that were half-matched at the time of the checkpoint.
  The guard covers resumes the watcher made; a job that loops after restarting in place
  pages through the `FlinkJobRestarting` alert (`docs/observability.md`).
- **The watcher could not be stopped.** Bash as PID 1 ignores SIGTERM unless it traps it,
  so `docker compose stop` waited 10 s and killed it (exit 137). It now traps the signal.

In production, Flink's high availability (Kubernetes or ZooKeeper) recovers jobs in place
with the same job graph, as the TaskManager drill does. The watcher stands in for it on a
laptop.

**4. The generator was killed on every stop.** Its SIGTERM handler set a
`multiprocessing.Event` that the main loop was waiting on, a deadlock, so Docker killed it
after 10 s (exit 137). The handler now only sets a flag; the generator stops in 1 s with
exit code 0.

**Also unplanned:** Docker Desktop shut down twice during this work, both times taking every
service with it. The jobs resumed from their retained checkpoints (chk-100, chk-165 and
chk-94), and the next reconciliation had 16 of 16 checks equal over 234,973 transactions.

**A measurement detail.** Lag is the newest Postgres row minus the newest row in the sink.
Right after traffic resumes from a pause, that difference includes the pause until the next
commit lands, so the first run reported a 299 s Iceberg peak that never happened. Waiting for
fresh data before each drill removed it.

## Load test

`python -m wallet.drills.load_test --rates 50,100,200,400,800,1200,1600` raises the rate step
by step. Each step runs the generator with one worker per 100 operations per second (fraud
scenarios off), warms up for 30 s, measures for 120 s, then stops the traffic and times how
long the sinks take to drain. Each step gets two verdicts: did the source reach its target
(95% of it), and did the pipeline keep up with whatever the source produced (ClickHouse p95
under 5 s, Iceberg never more than 90 s behind, drained within 2 minutes).

| Target/s | Achieved/s | Latency to ClickHouse p50 / p95 / p99 (s) | Peak lag ClickHouse / Iceberg (s) | Peak slot lag | Drain after stop | CPU % (generator / Postgres / Debezium / Redpanda / Flink TaskManager / ClickHouse) | Pipeline kept up |
|---|---|---|---|---|---|---|---|
| 50 | 50 | 1.1 / 1.9 / 2.2 | 5 / 30 | 18 MB | 27 s | 4 / 7 / 2 / 8 / 5 / 6 | yes |
| 100 | 100 | 1.1 / 1.8 / 2.1 | 5 / 22 | 24 MB | 20 s | 10 / 15 / 5 / 2 / 4 / 72 | yes |
| 200 | 199 | 1.0 / 1.7 / 1.9 | 5 / 31 | 79 MB | 20 s | 21 / 30 / 18 / 3 / 12 / 9 | yes |
| 400 | 398 | 1.0 / 1.6 / 1.7 | 5 / 25 | 95 MB | 11 s | 53 / 67 / 53 / 5 / 21 / 109 | yes |
| 800 | 796 | 1.1 / 1.7 / 1.9 | 7 / 29 | 106 MB | 11 s | 144 / 209 / 89 / 29 / 46 / 21 | yes |
| 1200 | 1165 | 1.1 / 1.6 / 2.0 | 9 / 32 | 152 MB | 12 s | 340 / 471 / 190 / 73 / 140 / 30 | yes |
| 1600 | 1367 (85%, source limit) | 1.0 / 1.6 / 1.8 | 9 / 25 | 249 MB | 38 s | 410 / 575 / 208 / 83 / 231 / 35 | yes |

How to read it:

- **The pipeline kept up at every rate the source produced.** Up to 1,367 operations per
  second, the time from the Postgres commit to the ClickHouse row stayed at p50 1.0-1.1 s
  and p95 1.6-1.9 s, and every transaction of every window arrived: 191,434 of 191,434 at
  the top step. Each operation changes about five rows (the transaction twice, one or two
  wallets, two ledger entries), so the top step put roughly 7,000 change events a second
  through Debezium.
- **Latency did not grow with the rate.** A good part of it is a fixed wait: ClickHouse's
  Kafka engine writes a block once a second (`kafka_flush_interval_ms = 1000`), so a row
  waits half a second on average.
- **The source gave out first.** At 1,600/s the 16 generator workers and Postgres got only
  1,367/s committed, on about 10 of the 22 CPUs. Each operation is one database transaction
  of four to six statements, each a round trip from Python, and a commit.
- **Where the pipeline would give out is not measured.** At the top step Debezium used
  2.1 cores, and a Postgres connector runs exactly one task, so more Connect workers would
  not spread that load. Its slot lag peaked at 249 MB, and the drain took 38 s, the only
  step over the 30 s that waiting for an Iceberg commit can add. The Flink TaskManager used
  2.3 cores for three jobs at parallelism 1, which can be raised. The Iceberg checkpoint
  took 0.9 s, against 0.1 s at 50/s, still far below its 30 s interval.
- **Drain times include waiting for the next Iceberg commit**, anywhere from 0 to 30 s, so
  differences below 30 s say little. That is why 50/s took longer to drain than 800/s.

Limits of this test:

- Everything ran on one laptop. The generator and Postgres used about 10 CPUs at the top
  step, the same CPUs the pipeline runs on.
- CPU is one `docker stats` reading per step, so it is noisy. ClickHouse's 72% and 109% at
  100/s and 400/s do not follow the rate; it used 21-35% at the top steps.
- Fraud scenarios were off. The fraud job still read every event, but no pattern matched.
- Each window is 2 minutes. Effects that need sustained load, such as small Iceberg files
  piling up or ClickHouse merges falling behind, are not covered.
- To find the pipeline's own limit, the source has to produce more: a generator that
  batches its writes, or Postgres and the generator on another machine.
