"""Load one GH Archive hour from the raw bucket into the Iceberg bronze table."""

from __future__ import annotations

from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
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


def ensure_table(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql(CREATE_TABLE)


def read_raw(spark: SparkSession, hour: datetime) -> DataFrame:
    """Read one raw hourly file with the envelope schema (no schema inference)."""
    return (
        spark.read.schema(ENVELOPE)
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(f"s3a://{RAW_BUCKET}/{raw_key(hour)}")
    )


def load_bronze(spark: SparkSession, hour: datetime) -> dict:
    """Replace the bronze partition for `hour` with the contents of its raw file.

    Returns {"rows": <rows written>, "corrupt": <lines that were not valid JSON>}.
    """
    ensure_table(spark)
    # TODO 1: raw = read_raw(spark, hour), then count all lines and corrupt lines in ONE agg,
    #         e.g. raw.agg(F.count("*"), F.count("id"), F.count("_corrupt_record")).
    #         (Spark refuses a query whose only referenced column is _corrupt_record.)
    # TODO 2: Build `bronze` from the rows where _corrupt_record is null, with the columns of
    #         CREATE_TABLE in that order: id -> event_id, type -> event_type,
    #         actor.id -> actor_id, actor.login -> actor_login, repo.id -> repo_id, ...
    #         Lineage columns:
    #           ingest_hour = F.lit(hour)
    #           source_file = F.col("_metadata.file_path")
    #           ingested_at = F.current_timestamp()
    # TODO 3: bronze.writeTo(BRONZE_TABLE).overwritePartitions()
    #         Only the partition of `hour` is replaced, so re-running an hour never duplicates
    #         rows. Careful: an empty DataFrame replaces nothing (old rows stay).
    # TODO 4: Return {"rows": ..., "corrupt": ...}.
    raise NotImplementedError("load_bronze: see the TODOs in jobs/gharchive/bronze.py")
