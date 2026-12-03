"""dbt silver and gold models, run whenever new bronze GH Archive data has been checked.

Scheduled on the `bronze_gh_events` asset: every successful gharchive_ingest check
queues a run. Several hours landing while dbt runs are picked up together by the next run,
because the incremental models select by load time (ingested_at).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import Asset, dag, task

BRONZE_EVENTS = Asset(name="bronze_gh_events")

DBT = "/home/airflow/dbt-venv/bin/dbt --no-use-colors"
# dbt only accepts --project-dir after the sub-command (dbt build --project-dir ...).
PROJECT = "--project-dir /opt/platform/dbt"


@dag(
    dag_id="gharchive_transform",
    schedule=[BRONZE_EVENTS],
    start_date=datetime(2026, 11, 29, tzinfo=UTC),
    catchup=False,
    # One dbt run at a time: parallel MERGEs into the same Iceberg tables would conflict.
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["gharchive", "dbt", "silver", "gold"],
    doc_md=__doc__,
)
def gharchive_transform():
    @task.bash
    def source_freshness() -> str:
        # Warns after 3 hours without new bronze data, fails after 12 (dbt/models/sources.yml).
        return f"{DBT} source freshness {PROJECT}"

    @task.bash
    def build() -> str:
        # Runs every model with its tests in dependency order; a failing test stops downstream.
        return f"{DBT} build {PROJECT}"

    source_freshness() >> build()


gharchive_transform_dag = gharchive_transform()
