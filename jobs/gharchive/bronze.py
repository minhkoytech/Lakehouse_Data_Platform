"""Load one GH Archive hour from the raw bucket into the Iceberg bronze table."""

from __future__ import annotations

import time
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from jobs.gharchive.source import RAW_BUCKET, raw_key

BRONZE_TABLE = "lake.bronze.gh_events"

# Typed envelope shared by every event type. `payload` is declared as a string, so Spark
# keeps its raw JSON text: its shape differs per event type and has changed over the years.
# The silver layer parses it per event type.
ENVELOPE = StructType(
    [
        StructField("id", StringType()),
        StructField("type", StringType()),
        StructField(
            "actor", StructType([StructField("id", LongType()), StructField("login", StringType())])
        ),
        StructField(
            "repo", StructType([StructField("id", LongType()), StructField("name", StringType())])
        ),
        StructField("org", StructType([StructField("login", StringType())])),
        StructField("public", BooleanType()),
        StructField("created_at", TimestampType()),
        StructField("payload", StringType()),
        # Lines that are not valid JSON land here instead of failing the whole job.
        StructField("_corrupt_record", StringType()),
    ]
)

CREATE_TABLE = f"""
CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
    event_id     STRING,
    event_type   STRING,
    actor_id     BIGINT,
    actor_login  STRING,
    repo_id      BIGINT,
    repo_name    STRING,
    org_login    STRING,
    is_public    BOOLEAN,
    created_at   TIMESTAMP,
    payload      STRING,
    ingest_hour  TIMESTAMP,
    source_file  STRING,
    ingested_at  TIMESTAMP
)
USING iceberg
PARTITIONED BY (hours(ingest_hour))
"""


def ensure_table(spark: SparkSession, attempts: int = 3) -> None:
    # Hourly runs execute in parallel (backfill + schedule). Two runs can race on
    # CREATE ... IF NOT EXISTS: the catalog creates the object for one and returns an error to
    # the other, although the object now exists. Retrying turns the race into a no-op.
    for attempt in range(1, attempts + 1):
        try:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
            spark.sql(CREATE_TABLE)
            return
        except Exception:
            if attempt == attempts:
                raise
            time.sleep(2 * attempt)


def read_raw(spark: SparkSession, hour: datetime) -> DataFrame:
    """Read one raw hourly file with the envelope schema (no schema inference)."""
    return (
        spark.read.schema(ENVELOPE)
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(f"s3a://{RAW_BUCKET}/{raw_key(hour)}")
    )


def load_bronze(spark: SparkSession, hour: datetime) -> dict:
    """Replace the bronze partition for `hour` with the contents of its raw file.

    Returns {"rows": <rows written>, "corrupt": <lines that were not valid JSON>,
             "duplicates": <repeated copies of an event inside the file, dropped>}.
    """
    ensure_table(spark)
    raw = read_raw(spark, hour)

    # One pass for all counts. Spark refuses a query whose only referenced column is
    # _corrupt_record, so the id counts ride along.
    stats = raw.agg(
        F.count("*").alias("lines"),
        F.count("id").alias("with_id"),
        F.count_distinct("id").alias("distinct_ids"),
        F.count("_corrupt_record").alias("corrupt"),
    ).first()
    # GH Archive files occasionally hold the same event twice (identical copies, e.g.
    # 2026-11-30 07:00). They are dropped here and counted, so check_bronze_hour can still
    # reconcile every line of the file.
    duplicates = stats["with_id"] - stats["distinct_ids"]
    rows = stats["lines"] - stats["corrupt"] - duplicates
    if rows == 0:
        # overwritePartitions() with no rows replaces nothing, so stale rows would survive.
        raise RuntimeError(f"no valid events in {raw_key(hour)}; refusing to write an empty hour")

    valid = raw.where(F.col("_corrupt_record").isNull()).dropDuplicates(["id"])
    bronze = valid.select(
        F.col("id").alias("event_id"),
        F.col("type").alias("event_type"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.col("org.login").alias("org_login"),
        F.col("public").alias("is_public"),
        F.col("created_at"),
        F.col("payload"),
        F.lit(hour).cast("timestamp").alias("ingest_hour"),
        F.col("_metadata.file_path").alias("source_file"),
        F.current_timestamp().alias("ingested_at"),
    )
    # Dynamic overwrite: only the partition of `hour` is replaced, so re-running an hour
    # never duplicates rows.
    bronze.writeTo(BRONZE_TABLE).overwritePartitions()
    return {"rows": rows, "corrupt": stats["corrupt"], "duplicates": duplicates}
