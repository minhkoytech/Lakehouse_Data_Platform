# Batch: GitHub events from raw files to gold tables

Every hour, the public GitHub events of [GH Archive](https://www.gharchive.org/) go from a
gzipped file to bronze (Spark), then to silver and gold (dbt on Trino), all in Iceberg tables.
Airflow runs each step and the checks between them. The scale test on a day of 2024 data is in
[benchmarks/README.md](../benchmarks/README.md).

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

## Ingest: GH Archive to bronze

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
for development, and a day of 2024 for the [scale test](#table-maintenance-and-scale-test).

Re-run any window (one backfill per DAG at a time):

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id gharchive_ingest \
  --from-date 2026-11-29T00:00:00 --to-date 2026-11-29T23:00:00 --reprocess-behavior completed
```

## Silver and gold with dbt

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
([why](observability.md#iceberg-metadata-of-the-streaming-tables)). The logic lives in
`jobs/maintenance.py`.

One day of 2024 data (2024-11-29, 5,187,969 events, 2.96 GB of gzip) went through the whole
pipeline in 20 minutes. Highlights from [benchmarks/README.md](../benchmarks/README.md):

| | Before | After |
|---|---|---|
| `silver_events` on disk, after backfill, then compaction, then sorting by `repo_id` | 714 MB, 24 files, 18 delete files | 87 MB, 5 files, no delete files |
| Events per type, whole table | 0.382 s | 0.089 s |
| Events of one repository | 0.487 s, 40.7 MB read | 0.119 s, 7.5 MB read |
| Top repositories of the day | 0.395 s from silver | 0.069 s from gold |
