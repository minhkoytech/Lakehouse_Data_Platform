# Observability, lineage and data contracts

Three questions an on-call engineer asks about a data platform, and where this repository
answers them:

| Question | Answer | Where |
|---|---|---|
| Is the data moving, and is it fresh? | Data-level SLIs, SLO burn-rate alerts, component alerts, one dashboard | profile `obs`: Prometheus, Alertmanager, exporters, Grafana |
| Where does this table come from, and what breaks if it changes? | OpenLineage events from Airflow, dbt and the streaming jobs, one graph | profile `lineage`: Marquez |
| Is the data what its consumers were promised? | Data contracts, tested in CI and hourly against the live stores | `contracts/`, DAG `data_contracts` |

```powershell
docker compose --profile stream --profile obs --profile lineage up -d
```

Prometheus http://localhost:9090, Alertmanager http://localhost:9093, Grafana dashboard
[Platform health](http://localhost:3000/d/platform-health), Marquez http://localhost:3001.
The obs and lineage profiles add about 3 GB of memory limits (Prometheus 1 GB; Marquez, its
database and UI 1.3 GB).

## Metrics: measure the data, not only the processes

The failure drills ([benchmarks/streaming.md](../benchmarks/streaming.md)) found a CDC stall
that every process metric missed: the Debezium connector and task reported `RUNNING` while
no change moved for 25 minutes. So the SLIs here are measured on the data itself, by a small
exporter (`observability/exporter.py`) that queries the stores when Prometheus scrapes it:

- **Freshness per sink**: the newest transaction in Postgres, ClickHouse and Iceberg. The
  recording rule `wallet:sink_lag_seconds` is the difference. The exporter reads the sinks
  before the source, so the lag can only be overstated, never hidden.
- **End-to-end latency**: from the Postgres commit to the ClickHouse row, for the
  transactions that arrived in the last 5 minutes (p50, p95, p99, and how many took over
  5 s). Counted by arrival, so a backlog counts when it lands.
- **Rejected messages**: rows in ClickHouse's dead-letter table per topic.
- **Iceberg tables**: last commit, records, data and delete files, snapshots, read from the
  REST catalog's metadata.
- **Data contracts**: the latest result of each contract on each server.
- **`data_probe_success` per probe**: a store that fails does not hide the others.

The components export their own metrics too: Postgres (`postgres-exporter`: replication slot
lag, WAL the slot may still hold), Redpanda (consumer group lag), Debezium (JMX exporter:
connector and task state, events read), Flink (job uptime, restarts, checkpoints), ClickHouse
(Kafka engine counters, inserts). Prometheus keeps 15 days or 2 GB.

## SLOs and alerts

| SLO | SLI | Target |
|---|---|---|
| Real-time freshness | `wallet:sink_lag_seconds{store="clickhouse"}` | under 60 s |
| Lake freshness | `wallet:sink_lag_seconds{store="iceberg"}` | under 5 min (one checkpoint is 30 s) |
| Latency | share of transactions over 5 s from commit to ClickHouse | at most 1% over 30 days |

The latency SLO uses multi-window burn-rate alerts (Google SRE workbook): 14.4 times the
error budget over an hour, still burning over the last 5 minutes, pages; 6 times over 6
hours opens a ticket. Every alert has promtool unit tests (`infra/prometheus/tests/`, in CI)
that replay its failure and check when it fires and what it says.

Rules for who gets woken up:

- **Symptoms page, causes open tickets.** Late, slow or soon-lost data pages
  (`severity: page`). A cause pages only when it is itself urgent: a dead broker, a
  replication slot close to invalidation. Everything else is a ticket for working hours.
- **One page per incident.** Alertmanager inhibits a downstream symptom while its known cause
  already pages: a stopped Debezium or Redpanda inhibits sink lag and the latency burn, a
  lost Flink job inhibits sink lag and restarts, a ClickHouse outage inhibits the probe that
  can no longer read it.
- **Every alert has a runbook** ([runbooks.md](runbooks.md)), linked from the alert itself.
  `tests/test_alert_rules.py` fails when an alert has no runbook section, no promtool test,
  no severity, or when an inhibit rule names an alert that does not exist.

23 alerts in 25 rules (sink lag has one rule per sink, the latency burn a page and a
ticket rule): 12 page rules and 13 ticket rules. Locally the receivers send nothing; alerts show in
Alertmanager and on the dashboard.

## Alerting drills: time to detect

`python -m wallet.drills.alert_drills` breaks one thing under traffic, polls Alertmanager
every 5 seconds, and records which alerts appear, when, and whether they page or are
inhibited. Then it repairs and times the recovery. The question is not only whether the
expected alert fires but whether anything else pages.

Results on 2026-12-05, traffic about 20 transactions a second, times from the injection:

| Drill | Expected alert | Everything else that appeared | After the repair |
|---|---|---|---|
| Debezium frozen (`docker pause`): alive, reads nothing, metrics unreachable | `DebeziumConnectorDown`, page, at 213 s | `WalletSinkLagging{sink=clickhouse}` at 206 s, inhibited; `ReplicationSlotInactive`, ticket, at 375 s (Postgres drops the silent client after 60 s) | all resolved in 44 s; nothing new during recovery |
| ClickHouse stopped | `ClickHouseDown`, page, at 150 s | `WalletSinkUnreadable{probe=clickhouse}` at 340 s, inhibited | all resolved in 44 s; nothing new during recovery |
| A failed transfer without a failure reason written to Postgres (no database constraint stops it) | `DataContractViolated`, ticket, on `source` and `lake` at 150 s (60 s of it waiting for CDC before the DAG run was triggered) | nothing | resolved 171 s after the row was fixed and the DAG re-run |

One page per incident in every drill. What the drills changed:

- **A ClickHouse outage paged twice.** The exporter cannot read a store that is down, so
  `WalletSinkUnreadable` (page) followed `ClickHouseDown` a few minutes later. Planning this
  drill against the rules showed it; ClickHouseDown now inhibits it, and the drill confirms.
- **A symptom can reach Alertmanager before its cause.** Sink lag fired 7 s before
  `DebeziumConnectorDown`. It did not page because Alertmanager holds a new group's first
  notification for `group_wait` (30 s), and by then the inhibition applied. The margin is
  set by the `for` durations of the two rules, so it is written down next to `group_wait`.
- **The latency SLI went blind during an outage.** It measured the transactions *created*
  in the last 5 minutes. While ClickHouse was down there were none to measure, and after
  the restart only the last 5 minutes of the backlog were counted: every transaction older
  than that, late by the whole outage, never reached the SLO. It now counts each
  transaction when it first arrives, so the whole backlog counts. Checked in a rerun: the
  6.6-minute ClickHouse stop delayed 7,930 transactions (counted in Postgres); the SLI now
  counted 7,965 slow ones as the backlog landed (the edges of the outage add a few). The old
  query would have counted 4,786, 60% of them, and less the longer the outage.
- **Drills spend the error budget like real incidents.** Four outages within one hour
  (three Debezium freezes, counting a drill run that was stopped and rerun, and the
  ClickHouse stop) took the hourly share of slow transactions to 21%, and the latency burn
  alert paged at 11:11 UTC, as designed: at that rate a month's budget lasts less than two
  days. The window outlasts the drills, too: the clean ClickHouse rerun at 12:13 raised no
  burn alert of its own, but 17 minutes after its repair the 6-hour ticket fired, because
  that window still held the morning's drills (10% slow). Drilling in production means
  accounting for that budget, or silencing the burn alerts for the drill window.

![The drills on the platform dashboard](images/platform-health-dashboard.png)

*The platform dashboard from 10:25 to 11:35 UTC: three Debezium freezes (Iceberg lag
ramps, consumer lag spikes, WAL held by the slot and released) and the ClickHouse stop at
11:02 (a 6.7-minute lag spike when it came back).*

## Iceberg metadata of the streaming tables

Found while checking the snapshot alert's threshold against real tables. Flink commits to
the five `lake.wallet.*` tables on every 30-second checkpoint, 2,880 snapshots a day, and
every commit writes a new `metadata.json` that lists every snapshot the table keeps, about
1.1 KB each. Nothing deleted the old files, and nightly maintenance kept 7 days of snapshots.

| `lake.wallet.transactions`, after 8 hours of commits | |
|---|---|
| Data | 178 MB |
| Metadata | 579 MB, of which 531 MB in 984 `metadata.json` files |
| At 7 days of snapshots | each commit would write a 22 MB file, and Trino would read it to plan every query |
| All five wallet tables | 2.2 GB of metadata for 0.34 GB of data (`users`: 468 MB for 16 MB) |

Fixes:

- The Flink sink tables delete old metadata files on commit and keep the last 20
  (`write.metadata.delete-after-commit.enabled`, in `infra/flink/sql/wallet_to_iceberg.sql`).
- Streaming tables keep 6 hours of snapshots, expired every hour by the DAG
  `iceberg_snapshot_expiry`; batch tables keep 7 days for time travel. Snapshots per
  streaming table went from 992 to 682 on the first run and stay under about 840; the alert
  `IcebergTooManySnapshots` moved from 5,000 to 2,000 to match.
- A guard: before expiring, the job checks that the Flink job committed to the table within
  the last 6 hours. A restored Flink job finds its last committed checkpoint in the table's
  snapshot history; if that snapshot were expired while the job was stopped, it would commit
  its last checkpoint's files a second time, which can bring back rows updated since. So
  expiry waits while the writer is stopped (a stopped writer adds no snapshots, and
  `FlinkJobNotRunning` pages for it).

## Lineage

Every job reports OpenLineage events to Marquez, so one graph runs from the GH Archive files
to the gold tables, and from the wallet database through Kafka and Flink into Iceberg,
ClickHouse and the reconciliation report:

- **Airflow** (OpenLineage provider): every task run. Tasks without a built-in extractor
  declare their datasets as `inlets` and `outlets`, built by `jobs/lineage.py` so that every
  job names a table the same way (`trino://trino:8080` + `lake.<schema>.<table>`).
- **dbt** runs through `dbt-ol`, which sends one job per model and test with column-level
  lineage, as children of the Airflow task that ran it.
- **Streaming jobs** run continuously and have no runs to report, so their lineage is code:
  `lineage/streaming.yml` lists the Debezium connector, the three Flink jobs and the two
  ClickHouse materialized views with their inputs and outputs, and `lineage-init` sends it
  on start. `tests/test_lineage.py` parses the connector config, the Flink SQL and the
  ClickHouse DDL and fails when the file and the code disagree.

The graph as Marquez holds it, from its lineage API (jobs as boxes, datasets as cylinders;
the five wallet tables drawn as one, dbt tests left out):

```mermaid
flowchart LR
    subgraph batch["GH Archive (Airflow, dbt)"]
        DL["gharchive_ingest.download"] --> RAW[("s3://raw<br/>gharchive")]
        RAW --> LD["gharchive_ingest.load"] --> BR[("lake.bronze.gh_events")]
        BR --> DS["dbt: 4 silver models"] --> SV[("lake.silver.*")]
        SV --> DG["dbt: gold models, dim_repo"] --> GD[("lake.gold.*")]
    end
    subgraph stream["E-wallet (Debezium, Flink, ClickHouse)"]
        PG[("wallet-db<br/>public.*")] --> CDC["wallet-cdc<br/>Debezium"] --> TOP[("Kafka<br/>wallet.public.*")]
        TOP --> ICE["wallet-cdc-to-iceberg<br/>Flink"] --> LW[("lake.wallet.*")]
        TOP --> AF["wallet-analytics-feed<br/>Flink"] --> FEED[("Kafka<br/>wallet.analytics.transactions")]
        FEED --> FR["wallet-fraud-alerts<br/>Flink"] --> FA[("Kafka<br/>wallet.fraud.alerts")]
        FEED --> MVT["transactions_queue<br/>ClickHouse MV"] --> CHT[("ClickHouse<br/>wallet.transactions")]
        FA --> MVF["fraud_alerts_queue<br/>ClickHouse MV"] --> CHF[("ClickHouse<br/>wallet.fraud_alerts")]
        PG & LW & CHT --> REC["wallet_reconciliation"] --> RR[("lake.wallet_ops<br/>daily_reconciliation")]
        PG & LW & CHT --> DC["data_contracts"] --> DCR[("lake.platform<br/>data_contract_checks")]
    end
```

In Marquez (http://localhost:3001) every node opens its runs, schema versions, and for dbt
models column-level lineage and test results.

## Data contracts

See [contracts/README.md](../contracts/README.md): ODCS v3.2 contracts for the wallet
transactions (Postgres and the lake copy) and the analytics feed (ClickHouse), checked in CI
(schema, breaking changes need a major version), against the code (Flink and ClickHouse DDL
in `tests/test_contracts.py`) and hourly against the live data, with results in
`lake.platform.data_contract_checks` and alerts on failures. Writing the first contract found
a column the pipeline reads that the repository's DDL did not create.
