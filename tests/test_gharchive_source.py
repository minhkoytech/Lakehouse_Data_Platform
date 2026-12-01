"""Unit tests for the GH Archive source helpers (no network, no Spark)."""

from __future__ import annotations

import gzip
from datetime import UTC, datetime

import pytest

from jobs.gharchive.source import download_to_raw, gharchive_url, raw_key

HOUR_5 = datetime(2026, 11, 29, 5, tzinfo=UTC)
EVENTS = b'{"id":"1","type":"WatchEvent"}\n{"id":"2","type":"ForkEvent"}\n'


class FakeResponse:
    def __init__(self, body: bytes, status: int = 200) -> None:
        self.body, self.status = body, status

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise RuntimeError(f"HTTP {self.status}")

    def iter_content(self, chunk_size: int):
        for start in range(0, len(self.body), chunk_size):
            yield self.body[start : start + chunk_size]


class FakeS3:
    def __init__(self) -> None:
        self.uploads: list[tuple[str, str, bytes]] = []

    def upload_file(self, path: str, bucket: str, key: str) -> None:
        with open(path, "rb") as fh:
            self.uploads.append((bucket, key, fh.read()))


def test_url_hour_is_not_zero_padded() -> None:
    assert gharchive_url(HOUR_5) == "https://data.gharchive.org/2026-11-29-5.json.gz"


def test_raw_key_is_partitioned_by_date_and_hour() -> None:
    assert raw_key(HOUR_5) == "gharchive/date=2026-11-29/hour=05/2026-11-29-5.json.gz"


def test_download_uploads_file_and_reports_lines() -> None:
    body = gzip.compress(EVENTS)
    requested: list[str] = []
    s3 = FakeS3()

    def http_get(url: str, **_: object) -> FakeResponse:
        requested.append(url)
        return FakeResponse(body)

    info = download_to_raw(HOUR_5, http_get=http_get, s3_client=s3)

    assert requested == [gharchive_url(HOUR_5)]
    assert s3.uploads == [("raw", raw_key(HOUR_5), body)]
    assert info == {
        "hour": "2026-11-29T05:00:00+00:00",
        "key": raw_key(HOUR_5),
        "bytes": len(body),
        "lines": 2,
    }


def test_unpublished_hour_raises_and_uploads_nothing() -> None:
    s3 = FakeS3()
    with pytest.raises(RuntimeError, match="404"):
        download_to_raw(HOUR_5, http_get=lambda url, **_: FakeResponse(b"", 404), s3_client=s3)
    assert s3.uploads == []


def test_truncated_gzip_is_rejected() -> None:
    s3 = FakeS3()
    truncated = gzip.compress(EVENTS)[:-10]
    with pytest.raises(EOFError):
        download_to_raw(HOUR_5, http_get=lambda url, **_: FakeResponse(truncated), s3_client=s3)
    assert s3.uploads == []
