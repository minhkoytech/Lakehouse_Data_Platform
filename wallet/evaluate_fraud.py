"""Score the fraud rules against the labelled scenarios the generator injected.

Ground truth: fraud_scenarios in Postgres (never captured by CDC).
Detections:   wallet.fraud_alerts in ClickHouse.

An alert detects a scenario when the rule equals the scenario kind, the wallet is the same,
and the alert's first event falls within [injected_at - 5 s, injected_at + 5 min].
Reports recall and precision per rule, and the detection delay: from the commit of the
transaction that completed the pattern to the alert row in ClickHouse.
"""

from __future__ import annotations

import base64
import json
import os
import statistics
import urllib.request
from datetime import UTC, datetime, timedelta

MATCH_BEFORE = timedelta(seconds=5)
MATCH_AFTER = timedelta(minutes=5)
# Scenarios younger than this may still be playing out; they are left out of the score.
SETTLE = timedelta(minutes=4)


def matches(scenario: dict, alert: dict) -> bool:
    return (
        alert["rule"] == scenario["kind"]
        and alert["wallet_id"] == scenario["wallet_id"]
        and scenario["injected_at"] - MATCH_BEFORE
        <= alert["first_event_at"]
        <= scenario["injected_at"] + MATCH_AFTER
    )


def score(scenarios: list[dict], alerts: list[dict], kinds: list[str]) -> dict[str, dict]:
    """Per rule: scenarios, detected, recall, alerts, true alerts, precision, delays (s)."""
    report = {}
    for kind in kinds:
        truth = [s for s in scenarios if s["kind"] == kind]
        raised = [a for a in alerts if a["rule"] == kind]
        detected = [s for s in truth if any(matches(s, a) for a in raised)]
        true_alerts = [a for a in raised if any(matches(s, a) for s in truth)]
        delays = [(a["ingested_at"] - a["last_event_at"]).total_seconds() for a in true_alerts]
        report[kind] = {
            "scenarios": len(truth),
            "detected": len(detected),
            "recall": len(detected) / len(truth) if truth else None,
            "alerts": len(raised),
            "true_alerts": len(true_alerts),
            "precision": len(true_alerts) / len(raised) if raised else None,
            "delays": delays,
        }
    return report


def clickhouse_alerts(since: datetime) -> list[dict]:
    url = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123")
    query = (
        "SELECT rule, wallet_id, first_event_at, last_event_at, ingested_at "
        "FROM wallet.fraud_alerts FINAL "
        f"WHERE first_event_at >= toDateTime64('{since:%Y-%m-%d %H:%M:%S}', 3, 'UTC') "
        "FORMAT JSONEachRow"
    )
    token = base64.b64encode(f"wallet:{os.environ['CLICKHOUSE_PASSWORD']}".encode()).decode()
    req = urllib.request.Request(
        url, data=query.encode(), headers={"Authorization": f"Basic {token}"}
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        rows = [json.loads(line) for line in resp.read().decode().splitlines() if line]
    for row in rows:
        row["wallet_id"] = int(row["wallet_id"])
        for col in ("first_event_at", "last_event_at", "ingested_at"):
            row[col] = datetime.fromisoformat(row[col]).replace(tzinfo=UTC)
    return rows


def postgres_scenarios() -> list[dict]:
    import psycopg

    dsn = (
        f"host={os.environ.get('WALLET_DB_HOST', 'wallet-db')} dbname=wallet user=wallet "
        f"password={os.environ['WALLET_DB_PASSWORD']}"
    )
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT kind, wallet_id, injected_at, completed_at IS NOT NULL, "
            "injected_at <= now() - %s FROM fraud_scenarios ORDER BY injected_at",
            (SETTLE,),
        )
        return [
            {"kind": k, "wallet_id": w, "injected_at": t, "completed": c, "settled": s}
            for k, w, t, c, s in cur.fetchall()
        ]


def main() -> None:
    import argparse

    from generator import FRAUD_KINDS

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--since",
        type=datetime.fromisoformat,
        help="score only scenarios injected from this time on, e.g. after a rule change "
        "(ISO 8601, UTC if no offset)",
    )
    args = parser.parse_args()

    injected = postgres_scenarios()
    if args.since:
        since = args.since if args.since.tzinfo else args.since.replace(tzinfo=UTC)
        injected = [s for s in injected if s["injected_at"] >= since]
    # A scenario cut short by a generator stop, or one that may still be playing out, is neither
    # a hit nor a miss: leave it out, and any alert it caused.
    scenarios = [s for s in injected if s["completed"] and s["settled"]]
    left_out = [s for s in injected if not (s["completed"] and s["settled"])]
    if not scenarios:
        raise SystemExit("no settled fraud scenarios yet; let the generator run a while")
    since = scenarios[0]["injected_at"] - MATCH_BEFORE
    until = scenarios[-1]["injected_at"] + MATCH_AFTER
    alerts = [
        a
        for a in clickhouse_alerts(since)
        if a["first_event_at"] <= until and not any(matches(s, a) for s in left_out)
    ]
    report = score(scenarios, alerts, list(FRAUD_KINDS))

    print(f"window: {since:%Y-%m-%d %H:%M} to {until:%H:%M} UTC")
    print(
        f"scored scenarios: {len(scenarios)}; left out (cut short or too recent): {len(left_out)}"
    )
    print(
        f"{'rule':<16} {'scenarios':>9} {'detected':>8} {'recall':>7} "
        f"{'alerts':>6} {'precision':>9} {'delay p50':>9} {'delay max':>9}"
    )
    for kind, r in report.items():
        recall = f"{r['recall']:.0%}" if r["recall"] is not None else "-"
        precision = f"{r['precision']:.0%}" if r["precision"] is not None else "-"
        p50 = f"{statistics.median(r['delays']):.1f} s" if r["delays"] else "-"
        worst = f"{max(r['delays']):.1f} s" if r["delays"] else "-"
        print(
            f"{kind:<16} {r['scenarios']:>9} {r['detected']:>8} {recall:>7} "
            f"{r['alerts']:>6} {precision:>9} {p50:>9} {worst:>9}"
        )


if __name__ == "__main__":
    main()
