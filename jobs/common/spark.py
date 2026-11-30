"""Spark session helper.

Jobs talk to the Spark Connect server in the `spark` container, so the caller
(Airflow, a notebook or your laptop) only needs the `pyspark-client` package, not a JVM.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

# From your laptop. Inside Docker, SPARK_REMOTE points at sc://spark:15002 instead.
DEFAULT_REMOTE = "sc://localhost:15002"


def get_spark() -> SparkSession:
    """Return a Spark Connect session for the platform's Spark server."""
    remote = os.environ.get("SPARK_REMOTE", DEFAULT_REMOTE)
    return SparkSession.builder.remote(remote).getOrCreate()
