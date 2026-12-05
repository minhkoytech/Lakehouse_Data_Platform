"""Alerting drills: break something on purpose and time how long until the right alert fires.

Each drill injects one failure while traffic flows, polls Alertmanager every 5 seconds and
records when each alert starts firing and whether it pages or is inhibited by its cause.
Then it repairs the failure and records how long the alerts take to resolve. The question
is not only "does the expected alert fire" but also "does anything else page".

    python -m wallet.drills.alert_drills                  # every drill
    python -m wallet.drills.alert_drills debezium-frozen

Needs the stream, obs and batch profiles up (batch for the contract drill) and Python 3.11+
on the host. Takes 10 to 15 minutes per drill.
"""

from __future__ import annotations

import argparse
import dataclasses
import time
import uuid
from collections.abc import Callable

from wallet.drills.stack import compose, http_json, psql

ALERTMANAGER = "http://localhost:9093/api/v2/alerts"
POLL_S = 5
RESOLVE_TIMEOUT_S = 900
# After the last alert resolves, keep watching this long: an alert caused by the recovery
# itself (the latency burn has `for: 2m`) would show up here.
QUIET_S = 180


@dataclasses.dataclass
class Drill:
    name: str
    what: str
    inject: Callable[[], None]
    repair: Callable[[], None]
    expect: str  # the alert that must fire, by name
    timeout_s: int = 480
    settle_s: int = 150  # after the expected alert fires: time for others to show up


def alert_key(labels: dict[str, str]) -> str:
    """Name, the labels that tell its instances apart, and severity: the latency burn has a
    page and a ticket rule under one name."""
    detail = ",".join(
        f"{k}={labels[k]}" for k in ("sink", "probe", "server", "job_name") if k in labels
    )
    return labels["alertname"] + (f"{{{detail}}}" if detail else "") + f" ({labels['severity']})"


def alert_name(key: str) -> str:
    return key.split("{")[0].split(" (")[0]


def active_alerts() -> dict[str, dict]:
    """Alerts Alertmanager holds now, firing or inhibited, by alert_key."""
    alerts = {}
    for alert in http_json(f"{ALERTMANAGER}?active=true&inhibited=true&silenced=true"):
        labels = alert["labels"]
        alerts[alert_key(labels)] = {
            "severity": labels.get("severity"),
            "inhibited_by": bool(alert["status"]["inhibitedBy"]),
        }
    return alerts


def record(seen: dict[str, dict], before: set[str], start: float, phase: str) -> set[str]:
    """Add alerts that were not active before the drill to seen; return those active now."""
    now = active_alerts()
    elapsed = round(time.monotonic() - start)
    for key, alert in now.items():
        if key in before:
            continue
        entry = seen.setdefault(key, {**alert, "after_s": elapsed, "phase": phase})
        entry["inhibited_by"] = entry["inhibited_by"] or alert["inhibited_by"]
    return set(now) - before


def watch(drill: Drill) -> dict:
    """Inject, record each alert's first appearance, repair, record when they are gone.

    Recovery is watched too: a backlog catching up can page on its own (latency, lag).
    """
    before = set(active_alerts())
    seen: dict[str, dict] = {}
    drill.inject()
    start = time.monotonic()
    fired_at = None
    while time.monotonic() - start < drill.timeout_s:
        record(seen, before, start, "failure")
        if fired_at is None and any(alert_name(k) == drill.expect for k in seen):
            fired_at = time.monotonic()
        if fired_at and time.monotonic() - fired_at > drill.settle_s:
            break
        time.sleep(POLL_S)

    drill.repair()
    repaired = time.monotonic()
    resolved, quiet_since = None, None
    while time.monotonic() - repaired < RESOLVE_TIMEOUT_S:
        if record(seen, before, start, "recovery"):
            resolved, quiet_since = None, None
        else:
            if quiet_since is None:
                quiet_since = time.monotonic()
                resolved = round(quiet_since - repaired)
            if time.monotonic() - quiet_since > QUIET_S:
                break
        time.sleep(POLL_S)
    return {
        "drill": drill.name,
        "what": drill.what,
        "detected_s": next(
            (a["after_s"] for k, a in seen.items() if alert_name(k) == drill.expect), None
        ),
        "repaired_s": round(repaired - start),
        "alerts": seen,
        "resolved_s": resolved,
    }


# ---------------------------------------------------------------------- drills


def bad_transaction() -> str:
    """A failed P2P transfer without a failure reason: no database constraint stops it,
    the contract's rule failures_have_a_reason does."""
    key = f"drill-{uuid.uuid4().hex[:12]}"
    psql(
        "INSERT INTO transactions (txn_id, idempotency_key, txn_type, from_wallet_id,"
        " to_wallet_id, amount, status)"
        f" SELECT gen_random_uuid(), '{key}', 'p2p', a.wallet_id, b.wallet_id, 1000, 'failed'"
        " FROM (SELECT wallet_id FROM wallets ORDER BY wallet_id LIMIT 1) a,"
        " (SELECT wallet_id FROM wallets ORDER BY wallet_id DESC LIMIT 1) b;"
    )
    return key


def contract_drill() -> Drill:
    state = {}

    def inject() -> None:
        state["key"] = bad_transaction()
        time.sleep(60)  # let CDC carry it to the lake copy (one Flink checkpoint)
        compose("exec", "-T", "airflow-scheduler", "airflow", "dags", "trigger", "data_contracts")

    def repair() -> None:
        # The producer fixes its bug and the row: an update, which CDC carries everywhere.
        psql(
            "UPDATE transactions SET failure_reason = 'drill: reason backfilled',"
            f" updated_at = now() WHERE idempotency_key = '{state['key']}';"
        )
        time.sleep(60)
        compose("exec", "-T", "airflow-scheduler", "airflow", "dags", "trigger", "data_contracts")

    return Drill(
        "contract-violated",
        "a failed transaction without a reason is written to Postgres; DAG run triggered",
        inject,
        repair,
        expect="DataContractViolated",
        settle_s=60,
    )


DRILLS = {
    "debezium-frozen": Drill(
        "debezium-frozen",
        "docker pause debezium: the worker is alive but does nothing, metrics unreachable",
        lambda: compose("pause", "debezium"),
        lambda: compose("unpause", "debezium"),
        expect="DebeziumConnectorDown",
        settle_s=240,  # ReplicationSlotInactive: Postgres drops the silent client after 60 s
    ),
    "clickhouse-down": Drill(
        "clickhouse-down",
        "docker stop clickhouse: the real-time store is gone",
        lambda: compose("stop", "clickhouse"),
        lambda: compose("start", "clickhouse"),
        expect="ClickHouseDown",
        settle_s=240,  # WalletSinkUnreadable needs 5 minutes
    ),
    "contract-violated": contract_drill(),
}


def report(result: dict) -> None:
    print(f"\n== {result['drill']}: {result['what']}")
    detected, resolved = result["detected_s"], result["resolved_s"]
    print(
        f"   detected after {detected} s; repaired at {result['repaired_s']} s;"
        f" all resolved {resolved} s after repair"
    )
    for key, alert in sorted(result["alerts"].items(), key=lambda kv: kv[1]["after_s"]):
        outcome = "inhibited" if alert["inhibited_by"] else "notified"
        print(f"   {alert['after_s']:>4} s  {key:<52} {outcome:<10} {alert['phase']}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("drills", nargs="*", help=f"some of: {', '.join(DRILLS)} (default all)")
    args = parser.parse_args()
    if unknown := set(args.drills) - set(DRILLS):
        parser.error(f"unknown drills: {', '.join(sorted(unknown))}")
    for name in args.drills or DRILLS:
        report(watch(DRILLS[name]))


if __name__ == "__main__":
    main()
