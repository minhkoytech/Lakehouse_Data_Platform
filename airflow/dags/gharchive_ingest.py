"""Hourly GH Archive ingestion: download -> raw bucket -> Iceberg bronze -> quality checks.

Paused at creation. Fill in the TODOs in jobs/gharchive/ first, then run one hour with
`airflow backfill create` before unpausing the schedule.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(
    dag_id="gharchive_ingest",
    # Airflow 3 cron schedules have no data interval by default (create_cron_data_intervals is
    # False). This timetable gives each run the hour before it: the run after 16:00 covers
    # [15:00, 16:00), so data_interval_start is the hour to ingest.
    schedule=CronDataIntervalTimetable("@hourly", timezone="UTC"),
    start_date=datetime(2026, 11, 29, tzinfo=UTC),
    catchup=False,
    max_active_runs=2,
    # GH Archive publishes hour H around H+1:05 UTC, so an early attempt may 404 and retry.
    default_args={"retries": 3, "retry_delay": timedelta(minutes=10)},
    tags=["gharchive", "bronze"],
    doc_md=__doc__,
)
def gharchive_ingest():
    # Imports live inside the tasks, so parsing this file needs neither pyspark nor boto3.

    @task
    def download(data_interval_start=None) -> dict:
        # A parameter named after a context value, with a None default, is filled in by Airflow.
        # Never pass a context name (run_id, data_interval_start, ...) as an argument yourself.
        from jobs.gharchive.source import download_to_raw

        return download_to_raw(data_interval_start)

    @task
    def load(raw_info: dict) -> dict:
        from jobs.common.spark import get_spark
        from jobs.gharchive.bronze import load_bronze

        spark = get_spark()
        try:
            return load_bronze(spark, datetime.fromisoformat(raw_info["hour"]))
        finally:
            spark.stop()

    @task
    def check(raw_info: dict, bronze_info: dict) -> None:
        from jobs.gharchive.checks import check_bronze_hour

        check_bronze_hour(
            hour=datetime.fromisoformat(raw_info["hour"]),
            raw_lines=raw_info["lines"],
            corrupt=bronze_info["corrupt"],
        )

    raw_info = download()
    check(raw_info, load(raw_info))


gharchive_ingest_dag = gharchive_ingest()
