"""Where GH Archive files live, and how one hour lands in the raw bucket.

Pure Python on purpose (no pyspark import), so unit tests and DAG parsing stay light.
"""

from __future__ import annotations

from datetime import datetime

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


def download_to_raw(hour: datetime) -> dict:
    """Download one hourly file into s3://raw and describe what landed.

    Returns a small JSON-serialisable dict (it travels between tasks through XCom), e.g.
        {"hour": "2026-11-29T15:00:00+00:00", "key": "gharchive/...", "bytes": 4781756,
         "lines": 3948}
    """
    # TODO 1: Stream gharchive_url(hour) into a temporary file:
    #         requests.get(url, stream=True, timeout=60), then response.raise_for_status().
    #         A 404 means the hour is not published yet (files appear around H+1:05 UTC);
    #         let it raise so Airflow retries the task later.
    # TODO 2: Count the lines with gzip.open(path, "rt", encoding="utf-8").
    #         Reading to the end also proves the download is a complete gzip file.
    # TODO 3: Upload with boto3.client("s3").upload_file(path, RAW_BUCKET, raw_key(hour)).
    #         Endpoint, region and credentials come from the AWS_* env vars in the containers.
    # TODO 4: Delete the temporary file, then return the dict described above,
    #         with "hour": hour.isoformat().
    raise NotImplementedError("download_to_raw: see the TODOs in jobs/gharchive/source.py")
