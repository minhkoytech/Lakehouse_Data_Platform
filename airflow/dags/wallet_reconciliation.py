"""Daily reconciliation of the e-wallet pipeline: Postgres against Iceberg and ClickHouse.

Runs after each UTC day closes. A mismatch fails the task; the retries give a lagging
pipeline (Iceberg commits every 30 s) time to catch up before the run is marked failed.
The report is in lake.wallet_ops.daily_reconciliation.

To check another day, or today so far, trigger the DAG with the config {"day": "YYYY-MM-DD"}.

Lineage: the task's inlets are the three copies it compares, its outlet the report.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from airflow.sdk import Param, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from jobs.lineage import clickhouse, lake, wallet_db

COMPARED = [
    wallet_db("transactions"),
    wallet_db("ledger_entries"),
    lake("wallet.transactions"),
    lake("wallet.ledger_entries"),
    clickhouse("wallet.transactions"),
]
REPORT = lake("wallet_ops.daily_reconciliation")


@dag(
    dag_id="wallet_reconciliation",
    # Each run covers one whole UTC day: the run after midnight checks the day that just ended.
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=10)},
    params={
        "day": Param(
            None,
            type=["null", "string"],
            format="date",
            description="UTC day to reconcile; empty means the run's data interval.",
        )
    },
    tags=["wallet", "reconciliation"],
    doc_md=__doc__,
)
def wallet_reconciliation():
    @task(inlets=COMPARED, outlets=[REPORT])
    def reconcile(data_interval_start=None, params=None) -> dict:
        from jobs.reconciliation import run_reconciliation

        if params and params.get("day"):
            return run_reconciliation(date.fromisoformat(params["day"]))
        return run_reconciliation(data_interval_start.date())

    reconcile()


wallet_reconciliation_dag = wallet_reconciliation()
