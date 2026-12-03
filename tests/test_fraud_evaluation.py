"""Unit tests for scoring fraud alerts against labelled scenarios."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from wallet.evaluate_fraud import score

T0 = datetime(2026, 12, 3, 8, 0, tzinfo=UTC)


def alert(rule: str, wallet: int, first_s: float, last_s: float, delay_s: float) -> dict:
    last = T0 + timedelta(seconds=last_s)
    return {
        "rule": rule,
        "wallet_id": wallet,
        "first_event_at": T0 + timedelta(seconds=first_s),
        "last_event_at": last,
        "ingested_at": last + timedelta(seconds=delay_s),
    }


def test_recall_precision_and_delay() -> None:
    scenarios = [
        {"kind": "velocity_p2p", "wallet_id": 1, "injected_at": T0},
        {"kind": "velocity_p2p", "wallet_id": 2, "injected_at": T0},
        {"kind": "topup_drain", "wallet_id": 3, "injected_at": T0},
    ]
    alerts = [
        alert("velocity_p2p", 1, 3, 15, 6.0),  # detects wallet 1
        alert("velocity_p2p", 9, 3, 15, 6.0),  # nothing injected on wallet 9: a false alert
        alert("topup_drain", 3, 0, 30, 4.0),  # detects wallet 3
    ]
    report = score(scenarios, alerts, ["velocity_p2p", "topup_drain", "failed_attempts"])

    assert report["velocity_p2p"]["recall"] == 0.5
    assert report["velocity_p2p"]["precision"] == 0.5
    assert report["velocity_p2p"]["delays"] == [6.0]
    assert report["topup_drain"]["recall"] == 1.0
    assert report["failed_attempts"]["recall"] is None
    assert report["failed_attempts"]["precision"] is None


def test_alert_for_the_wrong_rule_or_time_does_not_count() -> None:
    scenarios = [{"kind": "failed_attempts", "wallet_id": 5, "injected_at": T0}]
    alerts = [
        alert("velocity_p2p", 5, 1, 10, 1.0),  # other rule
        alert("failed_attempts", 5, 3600, 3610, 1.0),  # an hour later
    ]
    report = score(scenarios, alerts, ["failed_attempts"])
    assert report["failed_attempts"]["detected"] == 0
    assert report["failed_attempts"]["precision"] == 0.0
