"""Unit tests for the reconciliation comparison logic (no databases)."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

from jobs.reconciliation import compare, day_bounds, invariant, sql_literal

SOURCE = {
    ("payment", "succeeded"): (10, Decimal(500_000)),
    ("payment", "failed"): (2, Decimal(100_000_000)),
    ("p2p", "pending"): (1, Decimal(20_000)),
}


def test_identical_summaries_match() -> None:
    assert all(c.matched for c in compare("iceberg", SOURCE, dict(SOURCE)))


def test_missing_rows_and_amounts_are_mismatches() -> None:
    target = {("payment", "succeeded"): (9, Decimal(450_000))}
    checks = {(c.txn_type, c.status): c for c in compare("iceberg", SOURCE, target)}
    assert not checks[("payment", "succeeded")].matched
    assert checks[("payment", "failed")].actual_count == 0  # absent on the target
    assert not checks[("payment", "failed")].matched


def test_status_filter_ignores_transient_states() -> None:
    target = {k: v for k, v in SOURCE.items() if k[1] != "pending"}
    checks = compare("clickhouse", SOURCE, target, statuses=("succeeded", "failed"))
    assert len(checks) == 2 and all(c.matched for c in checks)


def test_invariant_expects_zero() -> None:
    assert invariant("postgres", "x", 0).matched
    assert not invariant("postgres", "x", 3).matched


def test_day_bounds_and_literals() -> None:
    start, end = day_bounds(date(2026, 12, 3))
    assert start == datetime(2026, 12, 3, tzinfo=UTC) and (end - start).days == 1
    assert sql_literal(date(2026, 12, 3)) == "DATE '2026-12-03'"
    assert sql_literal(start) == "TIMESTAMP '2026-12-03 00:00:00.000000 UTC'"
    assert sql_literal("it's") == "'it''s'"
    assert sql_literal(None) == "NULL" and sql_literal(True) == "true"
