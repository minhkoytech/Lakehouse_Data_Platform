"""Unit tests for the GH Archive source helpers (no network, no Spark)."""

from __future__ import annotations

from datetime import UTC, datetime

from jobs.gharchive.source import gharchive_url, raw_key

HOUR_5 = datetime(2026, 11, 29, 5, tzinfo=UTC)


def test_url_hour_is_not_zero_padded() -> None:
    assert gharchive_url(HOUR_5) == "https://data.gharchive.org/2026-11-29-5.json.gz"


def test_raw_key_is_partitioned_by_date_and_hour() -> None:
    assert raw_key(HOUR_5) == "gharchive/date=2026-11-29/hour=05/2026-11-29-5.json.gz"


# TODO: once download_to_raw works, test it without the network: monkeypatch requests.get
# to serve a tiny gzip file and boto3.client to a fake that records upload_file calls, then
# assert on the returned dict ("lines", "bytes", "key").
