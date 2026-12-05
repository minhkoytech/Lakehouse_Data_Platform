"""Failure drills for the streaming path, scripted so they can be repeated.

Each drill breaks one component while traffic keeps flowing, brings it back, measures how
long the sinks take to catch up, then proves nothing was lost or duplicated with the same
checks as the daily reconciliation (Postgres against Iceberg and ClickHouse, ledger
invariants).

    python -m wallet.drills.failure_drills                       # every drill
    python -m wallet.drills.failure_drills kafka-broker-down --down 60

Needs the stream and batch profiles up (the checks run in Airflow's image), Python 3.11+ and
Docker on the host. Takes about 4 minutes per drill.
"""

from __future__ import annotations

import argparse
import dataclasses
import time

from wallet.drills.stack import (
    FLINK_JOBS,
    LagMonitor,
    compose,
    connector_state,
    freshness,
    generator,
    job_restarts,
    liveness_restarts,
    reconcile,
    running_jobs,
    utc_now,
    wait_for,
    wait_for_iceberg_commits,
)

# Normal lag: ClickHouse about 2 s; Iceberg commits every 30 s, so up to about 40 s.
CAUGHT_UP_S = {"clickhouse": 10, "iceberg": 60}


@dataclasses.dataclass(frozen=True)
class Drill:
    service: str
    description: str
    how: str  # "stop" (graceful) or "kill" (SIGKILL, no shutdown)

    def fault(self) -> None:
        if self.how == "kill":
            compose("kill", "-s", "SIGKILL", self.service)
        else:
            compose("stop", self.service)

    def recover(self) -> None:
        compose("start", self.service)


DRILLS = {
    "kafka-broker-down": Drill("redpanda", "Redpanda, the only Kafka broker, stopped", "stop"),
    "source-db-down": Drill("wallet-db", "Postgres, the source database, stopped", "stop"),
    "kafka-connect-kill": Drill("debezium", "Kafka Connect (Debezium) killed", "kill"),
    "flink-taskmanager-kill": Drill("flink-taskmanager", "Flink TaskManager killed", "kill"),
    # No high availability: the JobManager loses its jobs, and flink-sql-submit resubmits them.
    "flink-jobmanager-kill": Drill("flink-jobmanager", "Flink JobManager killed", "kill"),
    "clickhouse-down": Drill("clickhouse", "ClickHouse stopped", "stop"),
}


def pipeline_running() -> bool:
    """Every component says it runs. Not enough on its own: the source-db-down drill once left
    the connector RUNNING while no change got through."""
    return set(FLINK_JOBS) <= set(running_jobs()) and connector_state() == "RUNNING"


def pipeline_fresh() -> bool:
    """Running, and both sinks within their normal lag of Postgres."""
    if not pipeline_running():
        return False
    lags = freshness()
    return all(lags[s] is not None and lags[s] < limit for s, limit in CAUGHT_UP_S.items())


def caught_up(lags: LagMonitor, store: str):
    def check() -> bool:
        lag = lags.sample().get(store)
        return lag is not None and lag < CAUGHT_UP_S[store]

    return check


def settle_and_reconcile() -> dict:
    """Pause traffic, let both sinks drain (two more Iceberg commits), run the checks, resume."""
    generator("stop")
    try:
        wait_for(lambda: (freshness()["clickhouse"] or 99) < 1, timeout=120)
        wait_for_iceberg_commits(2)
        return reconcile()
    finally:
        generator("start")


def run(name: str, down: float) -> dict:
    drill = DRILLS[name]
    print(f"\n=== {name}: {drill.description} for {down:.0f} s, traffic flowing", flush=True)
    if wait_for(pipeline_fresh, timeout=600) is None:
        raise SystemExit(f"pipeline not caught up before the drill ({freshness()}); fix it first")
    before = running_jobs()
    restarts = {job: job_restarts(jid) for job, jid in before.items()}
    started = utc_now()
    lags = LagMonitor()

    drill.fault()
    time.sleep(3)
    state = compose("ps", "-a", "--format", "{{.State}}", drill.service).strip()
    print(f"  {drill.service} is {state}", flush=True)
    end = time.monotonic() + down
    while time.monotonic() < end:
        time.sleep(5)
        lags.sample()
    drill.recover()
    print("  started again; waiting for the pipeline to catch up", flush=True)

    healthy_after = wait_for(pipeline_running, timeout=300)
    if healthy_after is None:
        print(f"  NOT HEALTHY: jobs {sorted(running_jobs())}, connector {connector_state()}")
        after_s = {"clickhouse": None, "iceberg": None}
    else:
        after_s = {store: wait_for(caught_up(lags, store), timeout=600) for store in CAUGHT_UP_S}
    now = running_jobs()
    # A job with a new id was lost and submitted again; the others restarted in place.
    resubmitted = sorted(job for job in now if job in before and now[job] != before[job])
    in_place = sum(
        job_restarts(jid) - restarts[job] for job, jid in now.items() if before.get(job) == jid
    )
    checks = settle_and_reconcile()
    result = {
        "drill": name,
        "down_s": down,
        "healthy_after_s": healthy_after,
        "clickhouse_caught_up_s": after_s["clickhouse"],
        "iceberg_caught_up_s": after_s["iceberg"],
        "peak_clickhouse_lag_s": round(lags.peak["clickhouse"], 1),
        "peak_iceberg_lag_s": round(lags.peak["iceberg"], 1),
        "peak_slot_lag_mb": round(lags.peak["slot_mb"], 1),
        "flink_restarts": in_place,
        "resubmitted": resubmitted,
        "connect_liveness_restarts": liveness_restarts(started),
        "checks": checks["checks"],
        "mismatches": checks["mismatches"],
    }
    result["passed"] = not result["mismatches"] and None not in after_s.values()
    for key, value in result.items():
        if key != "drill":
            print(f"  {key}: {value}", flush=True)
    return result


def table(results: list[dict]) -> str:
    def seconds(value) -> str:
        return "timed out" if value is None else f"{value:.0f} s"

    def recovery(r: dict) -> str:
        if r["resubmitted"]:
            text = f"Flink: {len(r['resubmitted'])} lost, resubmitted from checkpoints"
        else:
            text = f"Flink: {r['flink_restarts']} restarts in place"
        if r.get("connect_liveness_restarts"):
            text += "; Connect worker restarted by its liveness probe"
        return text

    # Catch-up times count from the moment every component runs again.
    lines = [
        "| Drill | Down | Running again after | Then caught up: ClickHouse / Iceberg "
        "| Peak lag ClickHouse / Iceberg | Recovery | Reconciliation |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in results:
        verdict = f"{r['checks'] - len(r['mismatches'])} of {r['checks']} equal"
        lines.append(
            f"| `{r['drill']}` | {r['down_s']:.0f} s | {seconds(r['healthy_after_s'])} "
            f"| {seconds(r['clickhouse_caught_up_s'])} / {seconds(r['iceberg_caught_up_s'])} "
            f"| {r['peak_clickhouse_lag_s']:.0f} s / {r['peak_iceberg_lag_s']:.0f} s "
            f"| {recovery(r)} | {verdict} |"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("drills", nargs="*", metavar="DRILL", help=", ".join(DRILLS))
    parser.add_argument("--down", type=float, default=60, help="seconds the component stays down")
    args = parser.parse_args()
    unknown = set(args.drills) - set(DRILLS)
    if unknown:
        parser.error(f"unknown drill(s): {', '.join(sorted(unknown))}")
    results = [run(name, args.down) for name in (args.drills or DRILLS)]
    print("\n" + table(results))
    if not all(r["passed"] for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
