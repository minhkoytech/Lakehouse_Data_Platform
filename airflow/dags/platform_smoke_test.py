"""Smoke test for the local lakehouse platform.

Trigger it after `docker compose up` to check that every layer works together:
object storage -> Spark Connect writes an Iceberg table -> Trino reads it back.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime

from airflow.sdk import dag, task

SMOKE_TABLE = "lake.platform.smoke_test"


@dag(
    dag_id="platform_smoke_test",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["platform", "smoke-test"],
    doc_md=__doc__,
)
def platform_smoke_test():
    @task
    def check_object_storage() -> None:
        import boto3

        # Endpoint, region and credentials come from the AWS_* environment variables.
        s3 = boto3.client("s3")
        buckets = {bucket["Name"] for bucket in s3.list_buckets()["Buckets"]}
        missing = {"raw", "warehouse"} - buckets
        if missing:
            raise RuntimeError(f"Missing buckets {sorted(missing)}. Did storage-init run?")

    # Task arguments must not reuse Airflow context names (run_id, ds, ti, ...), so the
    # rendered run id is passed in as `smoke_run_id`.
    @task
    def write_iceberg_with_spark(smoke_run_id: str) -> None:
        from jobs.common.spark import get_spark

        spark = get_spark()
        try:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.platform")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {SMOKE_TABLE} "
                "(run_id STRING, checked_at TIMESTAMP) USING iceberg"
            )
            incoming = spark.createDataFrame(
                [(smoke_run_id, datetime.now(UTC))],
                schema="run_id STRING, checked_at TIMESTAMP",
            )
            incoming.createOrReplaceTempView("incoming")
            # MERGE keeps the task idempotent: re-running a DAG run never duplicates its row.
            spark.sql(
                f"""
                MERGE INTO {SMOKE_TABLE} AS t
                USING incoming AS s
                ON t.run_id = s.run_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """
            )
        finally:
            spark.stop()

    @task
    def read_with_trino(smoke_run_id: str) -> None:
        import trino

        conn = trino.dbapi.connect(
            host=os.environ["TRINO_HOST"],
            port=int(os.environ["TRINO_PORT"]),
            user="airflow",
            catalog="lake",
            schema="platform",
        )
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM smoke_test WHERE run_id = ?", [smoke_run_id])
        (rows,) = cur.fetchone()
        if rows != 1:
            raise RuntimeError(f"Expected 1 row for run_id={smoke_run_id}, Trino saw {rows}")

    smoke_run_id = "{{ run_id }}"
    (
        check_object_storage()
        >> write_iceberg_with_spark(smoke_run_id)
        >> read_with_trino(smoke_run_id)
    )


platform_smoke_test_dag = platform_smoke_test()
