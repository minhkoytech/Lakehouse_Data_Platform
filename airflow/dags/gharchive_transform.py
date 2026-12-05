"""dbt silver and gold models, run whenever new bronze GH Archive data has been checked.

Scheduled on the `bronze_gh_events` asset: every successful gharchive_ingest check
queues a run. Several hours landing while dbt runs are picked up together by the next run,
because the incremental models select by load time (ingested_at).

Lineage: dbt-ol runs dbt, then sends one OpenLineage job per model and test (datasets,
schemas, test results) as children of the build task's run, so Marquez links the models to
this DAG run.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import Asset, dag, task

BRONZE_EVENTS = Asset(name="bronze_gh_events")

DBT = "/home/airflow/dbt-venv/bin/dbt --no-use-colors"
# dbt-ol calls `dbt` from PATH.
DBT_OL = "PATH=/home/airflow/dbt-venv/bin:$PATH dbt-ol --no-use-colors"
# dbt only accepts --project-dir after the sub-command (dbt build --project-dir ...).
PROJECT = "--project-dir /opt/platform/dbt"
OL_MACROS = "{{ macros.OpenLineageProviderPlugin"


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

    # The parent of dbt-ol's events: this task's OpenLineage run, and the DAG run above it.
    @task.bash(
        env={
            "OPENLINEAGE_PARENT_ID": OL_MACROS + ".lineage_parent_id(task_instance) }}",
            "OPENLINEAGE_ROOT_PARENT_ID": OL_MACROS + ".lineage_root_parent_id(task_instance) }}",
        },
        append_env=True,
    )
    def build() -> str:
        # Runs every model with its tests in dependency order; a failing test stops downstream.
        return f"{DBT_OL} build {PROJECT}"

    source_freshness() >> build()


gharchive_transform_dag = gharchive_transform()
