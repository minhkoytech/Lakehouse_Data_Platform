# Benchmarks: one day of 2024 GH Archive data

Setup: one laptop (Core Ultra 7 155H, 32 GB RAM), Docker Desktop with about 15 GB for the
stack. Trino 484 single node with 6 GB; Spark 4.0.1 in local mode with a 4 GB driver.

The streaming path's failure drills and load test are in [streaming.md](streaming.md).

## Ingest: 2024-11-29 against 2026-11-29

| | 2026-11-29 | 2024-11-29 |
|---|---|---|
| Events | 97,343 | 5,187,969 (53 times more) |
| Events per hour | 3,784 to 4,531 | 166,690 to 264,448 |
| `PushEvent` | 0 | 2,973,036 (57%) |
| Raw gzip files | about 125 MB | 2,963 MB |
| Bronze Parquet | about 118 MB | 2,034 MB (31% smaller than the gzip) |
| Task time per hour, average | download 2.5 s, load 3.0 s, check 0.7 s | download 25.8 s, load 38.9 s, check 1.9 s |
| Whole day | about 80 s | 20 min, including dbt (2 hours in parallel) |

dbt ran 10 times during the 2024 backfill, triggered by the bronze asset: 107 s on average,
182 s at most. The first attempt ran out of Trino memory (per-query limit of about 990 MB at
4 GB). Trino now gets 6 GB and 2 GB per query (`infra/trino/config.properties`).

## Queries: before and after table maintenance

Median of 3 runs after one warm-up run. "Read MB" is what Trino read from storage.

| Query | After backfill | After compaction | After sorting by `repo_id` |
|---|---|---|---|
| Top repositories of the day, from gold | 0.099 s, 27.0 MB | 0.085 s, 4.5 MB | 0.069 s, 4.5 MB |
| Top repositories of the day, from silver | 0.395 s, 34.4 MB | 0.192 s, 21.0 MB | 0.136 s, 3.4 MB |
| Events of one repository (no date filter) | 0.487 s, 40.7 MB | 0.192 s, 25.1 MB | 0.119 s, 7.5 MB |
| Events per type, one day | 0.389 s, 7.3 MB | 0.089 s, 1.6 MB | 0.096 s, 1.0 MB |
| Events per type, whole table | 0.382 s, 11.1 MB | 0.084 s, 3.2 MB | 0.089 s, 2.6 MB |

| `silver_events` layout | After backfill | After compaction | After sorting |
|---|---|---|---|
| Data files | 24 | 6 | 5 |
| Data size | 714.1 MB | 170.2 MB | 86.9 MB |
| Delete files | 18 | 0 | 0 |

`gold_repo_daily_activity` went from 24 data files, 19 delete files and 36.5 MB to 5 files,
no delete files and 7.0 MB.

## What the numbers say

- **MERGE leaves debris.** Iceberg MERGE in Trino writes new data files plus delete files
  (merge-on-read), and the incremental models deliberately re-merge 10 minutes of overlap.
  After the backfill, 76% of `silver_events` on disk was dead rows. Compaction
  (`ALTER TABLE ... EXECUTE optimize`) removed it and made every query 2 to 4.6 times faster.
  The `lakehouse_maintenance` DAG now does this every night.
- **Sorting pays twice.** With `sorted_by = ARRAY['repo_id']`, rows of one repository sit
  together: the table compressed to half its size, and a single-repository lookup read 70%
  fewer bytes. The row count Trino processed did not drop, because a day of data is still one
  Parquet file with one row group. File-level skipping needs several files per partition,
  which a larger window would give.
- **Gold earns its place.** The top-repositories question reads 879 thousand pre-aggregated
  rows from gold instead of 5.2 million events from silver.
- **Partition pruning works but barely shows here.** The one-day query reads less than the
  whole-table query, but this one day holds 95% of all events.
- **Caveats.** One node, warm caches and tables under 1 GB: every query stays under half a
  second, so the relative changes matter more than the absolute times. The next bottleneck
  is `dim_repo`, which is rebuilt from all events on every dbt run (about 1 million
  repositories after this backfill).

## Reproduce

```bash
pip install -r requirements-dev.txt
docker compose exec airflow-scheduler airflow backfill create --dag-id gharchive_ingest \
  --from-date 2024-11-29T00:00:00 --to-date 2024-11-29T23:00:00 --max-active-runs 2
python benchmarks/run_benchmarks.py --label 1-after-backfill --day 2024-11-29
# compaction, then: --label 2-compacted
# sorted_by + optimize(file_size_threshold => '1GB'), then: --label 3-sorted
```

Raw results are in `results/*.json`.
