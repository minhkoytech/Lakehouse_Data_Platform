"""Unit tests for the bronze quality rules (no Trino needed)."""

from __future__ import annotations

from datetime import UTC, datetime

from jobs.gharchive.checks import evaluate

HOUR = datetime(2026, 11, 29, 15, tzinfo=UTC)


def test_healthy_hour_passes() -> None:
    assert evaluate(HOUR, raw_lines=100, corrupt=2, duplicates=0, result=(98, 98, 0, 0)) == []


def test_dropped_source_duplicates_still_reconcile() -> None:
    # 100 lines: 1 corrupt, 1 repeated copy of an event, 98 written.
    assert evaluate(HOUR, raw_lines=100, corrupt=1, duplicates=1, result=(98, 98, 0, 0)) == []


def test_lost_rows_fail() -> None:
    failures = evaluate(HOUR, raw_lines=100, corrupt=0, duplicates=0, result=(90, 90, 0, 0))
    assert any("row count" in f for f in failures)


def test_duplicates_and_null_ids_in_bronze_fail() -> None:
    failures = evaluate(HOUR, raw_lines=100, corrupt=0, duplicates=0, result=(100, 95, 1, 0))
    assert any("duplicates" in f for f in failures)
    assert any("null event_id" in f for f in failures)


def test_events_outside_the_hour_only_warn() -> None:
    assert evaluate(HOUR, raw_lines=100, corrupt=0, duplicates=0, result=(100, 100, 0, 3)) == []
