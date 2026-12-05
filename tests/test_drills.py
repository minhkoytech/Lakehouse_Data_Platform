"""Unit tests for the pure parts of the failure drills and the load test (no Docker)."""

from __future__ import annotations

import pytest

from wallet.drills.failure_drills import table as drill_table
from wallet.drills.load_test import keeps_up, parse_quantiles, source_reached, workers_for
from wallet.drills.load_test import table as load_table
from wallet.drills.stack import parse_total_lag

RPK_DESCRIBE = """\
GROUP                  clickhouse-wallet
COORDINATOR-NODE       0
STATE                  Stable
MEMBERS                1
TOTAL-LAG              1234

TOPIC                          PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
wallet.analytics.transactions  0          1000            2234            1234
"""


def test_parse_total_lag() -> None:
    assert parse_total_lag(RPK_DESCRIBE) == 1234
    assert parse_total_lag("GROUP x\nSTATE Dead\n") is None


def test_parse_quantiles() -> None:
    assert parse_quantiles("[1012.5,1890,2210]") == [1012.5, 1890.0, 2210.0]
    assert parse_quantiles("[nan,nan,nan]") == [None, None, None]


@pytest.mark.parametrize(("rate", "workers"), [(20, 1), (100, 1), (101, 2), (800, 8)])
def test_workers_for(rate: float, workers: int) -> None:
    assert workers_for(rate) == workers


def step(**overrides) -> dict:
    base = {
        "target_tps": 400,
        "achieved_tps": 398,
        "p95_ms": 1900,
        "peak_iceberg_lag_s": 40,
        "drain_s": 30,
    }
    return base | overrides


def test_keeps_up() -> None:
    assert keeps_up(step())
    assert not keeps_up(step(p95_ms=7000))  # ClickHouse fell behind
    assert not keeps_up(step(peak_iceberg_lag_s=200))  # Iceberg fell behind
    assert not keeps_up(step(drain_s=None))  # backlog did not drain


def test_a_source_short_of_its_target_is_not_a_pipeline_failure() -> None:
    short = step(achieved_tps=300)
    assert not source_reached(short)
    assert keeps_up(short)
    row = load_table(
        [
            short
            | {
                "p50_ms": 1000,
                "p99_ms": 2000,
                "peak_clickhouse_lag_s": 5,
                "peak_slot_lag_mb": 90,
                "cpu": {},
            }
        ]
    ).splitlines()[-1]
    assert "| 300 (75%, source limit) |" in row
    assert row.endswith("| yes |")


def test_drill_table_shows_timeouts_and_mismatches() -> None:
    result = {
        "drill": "clickhouse-down",
        "down_s": 60,
        "healthy_after_s": 4.1,
        "peak_clickhouse_lag_s": 75.2,
        "peak_iceberg_lag_s": 31,
        "clickhouse_caught_up_s": None,
        "iceberg_caught_up_s": 4.9,
        "flink_restarts": 0,
        "resubmitted": [],
        "checks": 16,
        "mismatches": [{"target": "clickhouse"}],
    }
    row = drill_table([result]).splitlines()[-1]
    assert "| 60 s | 4 s | timed out / 5 s |" in row
    assert "15 of 16 equal" in row
    assert "0 restarts in place" in row

    assert "liveness" not in row

    result["resubmitted"] = ["wallet-cdc-to-iceberg"]
    result["connect_liveness_restarts"] = 1
    row = drill_table([result]).splitlines()[-1]
    assert "1 lost, resubmitted from checkpoints" in row
    assert "Connect worker restarted by its liveness probe" in row


def test_alert_drill_records_new_alerts_once(monkeypatch: pytest.MonkeyPatch) -> None:
    from wallet.drills import alert_drills

    polls = iter(
        [
            {"Old": {"severity": "ticket", "inhibited_by": False}},
            {
                "Old": {"severity": "ticket", "inhibited_by": False},
                "WalletSinkLagging{sink=clickhouse}": {"severity": "page", "inhibited_by": True},
            },
            {},
        ]
    )
    monkeypatch.setattr(alert_drills, "active_alerts", lambda: next(polls))
    seen: dict = {}
    start = alert_drills.time.monotonic()
    assert alert_drills.record(seen, {"Old"}, start, "failure") == set()
    active = alert_drills.record(seen, {"Old"}, start, "failure")
    assert active == {"WalletSinkLagging{sink=clickhouse}"}
    assert alert_drills.record(seen, {"Old"}, start, "recovery") == set()
    assert list(seen) == ["WalletSinkLagging{sink=clickhouse}"]
    assert seen["WalletSinkLagging{sink=clickhouse}"]["inhibited_by"] is True
    assert seen["WalletSinkLagging{sink=clickhouse}"]["phase"] == "failure"


def test_alert_key_tells_page_and_ticket_apart() -> None:
    from wallet.drills.alert_drills import alert_key, alert_name

    burn = {"alertname": "WalletLatencySloBurn", "pipeline": "wallet"}
    assert alert_key(burn | {"severity": "page"}) != alert_key(burn | {"severity": "ticket"})
    lag = {"alertname": "WalletSinkLagging", "sink": "iceberg", "severity": "page"}
    assert alert_key(lag) == "WalletSinkLagging{sink=iceberg} (page)"
    assert alert_name(alert_key(lag)) == "WalletSinkLagging"
