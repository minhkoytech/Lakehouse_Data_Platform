"""Daily Iceberg table maintenance through Trino.

Hourly loads and dbt MERGEs leave many small data files plus delete files behind, and every
commit adds a snapshot. Readers pay for all of it: more files to open, deletes to apply at
read time. Each night this DAG, per table:

1. optimize: rewrites small files and applies pending deletes (compaction);
2. expire_snapshots: drops snapshots older than 7 days, so their files can be removed;
3. remove_orphan_files: deletes files no snapshot references any more (e.g. failed writes).

7 days is Trino's minimum retention for the last two; time travel works within that window.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task

TABLES = [
    "bronze.gh_events",
    "silver.silver_events",
    "silver.silver_pull_request_events",
    "silver.silver_issue_events",
    "silver.silver_releases",
    "gold.gold_repo_daily_activity",
    # Written by the Flink CDC job in upsert mode: equality deletes pile up fastest here.
    "wallet.users",
    "wallet.wallets",
    "wallet.merchants",
    "wallet.transactions",
    "wallet.ledger_entries",
]


@dag(
    dag_id="lakehouse_maintenance",
    schedule="0 3 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["iceberg", "maintenance"],
    doc_md=__doc__,
)
def lakehouse_maintenance():
    @task(max_active_tis_per_dag=1)
    def maintain(table: str) -> dict:
        from jobs.maintenance import maintain_table

        return maintain_table(table)

    # One mapped task per table, one at a time: each rewrite already uses the whole node.
    maintain.expand(table=TABLES)


lakehouse_maintenance_dag = lakehouse_maintenance()
