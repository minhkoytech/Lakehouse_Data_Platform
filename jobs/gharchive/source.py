"""Where GH Archive files live, and how one hour lands in the raw bucket.

Pure Python on purpose (no pyspark import), so unit tests and DAG parsing stay light.
"""

from __future__ import annotations

import gzip
import os
import tempfile
from collections.abc import Callable
from datetime import datetime
from typing import Any

BASE_URL = "https://data.gharchive.org"
RAW_BUCKET = "raw"
RAW_PREFIX = "gharchive"


def gharchive_url(hour: datetime) -> str:
    """Public URL of one hourly file. GH Archive does not zero-pad the hour (-5, not -05)."""
    return f"{BASE_URL}/{hour:%Y-%m-%d}-{hour.hour}.json.gz"


def raw_key(hour: datetime) -> str:
    """Object key in the raw bucket, partitioned Hive-style by date and hour."""
    filename = gharchive_url(hour).rsplit("/", 1)[1]
    return f"{RAW_PREFIX}/date={hour:%Y-%m-%d}/hour={hour:%H}/{filename}"


def count_gzip_lines(path: str) -> int:
    """Count lines in a gzip file. Reading to the end also proves the file is complete:
    a truncated download raises EOFError here instead of landing in raw."""
    with gzip.open(path, "rb") as fh:
        return sum(1 for _ in fh)


def download_to_raw(
    hour: datetime,
    *,
    http_get: Callable[..., Any] | None = None,
    s3_client: Any | None = None,
) -> dict:
    """Download one hourly file into s3://raw and describe what landed.

    Returns a small JSON-serialisable dict (it travels between tasks through XCom), e.g.
        {"hour": "2026-11-29T15:00:00+00:00", "key": "gharchive/...", "bytes": 4781756,
         "lines": 3948}

    `http_get` and `s3_client` are injectable so tests run without network or storage.
    """
    if http_get is None:
        import requests

        http_get = requests.get
    if s3_client is None:
        import boto3

        # Endpoint, region and credentials come from the AWS_* env vars in the containers.
        s3_client = boto3.client("s3")

    url = gharchive_url(hour)
    key = raw_key(hour)
    fd, path = tempfile.mkstemp(suffix=".json.gz")
    try:
        # A 404 means the hour is not published yet (files appear around H+1:05 UTC).
        # raise_for_status() fails the task, and Airflow retries it later.
        with os.fdopen(fd, "wb") as out, http_get(url, stream=True, timeout=60) as response:
            response.raise_for_status()
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                out.write(chunk)

        lines = count_gzip_lines(path)
        size = os.path.getsize(path)
        # Same key every time, so re-running an hour overwrites instead of duplicating.
        s3_client.upload_file(path, RAW_BUCKET, key)
    finally:
        os.remove(path)

    return {"hour": hour.isoformat(), "key": key, "bytes": size, "lines": lines}
