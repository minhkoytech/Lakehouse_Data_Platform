"""Stepped load test of the streaming path: where does it stop keeping up?

For each target rate the generator runs with enough workers (fraud scenarios off). After a
warm-up, one window is measured:

- achieved rate: transactions committed in Postgres per second;
- end-to-end latency from the Postgres commit to the ClickHouse row: p50, p95, p99;
- peak lag of ClickHouse and Iceberg behind Postgres, and of the replication slot (Debezium);
- CPU of the pipeline's containers, sampled in the middle of the window.

Then traffic stops and the time to drain the backlog is measured. Each step gets two
verdicts. The source reached its target when Postgres committed 95% of the requested rate.
The pipeline kept up with whatever the source produced when ClickHouse p95 stayed under 5 s,
Iceberg never trailed by more than 90 s and the backlog drained within 2 minutes.

    python -m wallet.drills.load_test --rates 50,100,200,400,800 --window 120

Needs the stream profile up, Python 3.11+ and Docker on the host. Restores the generator's
settings from .env at the end.
"""

from __future__ import annotations

import argparse
import math
import time

from wallet.drills.stack import (
    FLINK_REST,
    LagMonitor,
    clickhouse,
    container_cpu,
    freshness,
    generator,
    http_json,
    psql,
    running_jobs,
    wait_for,
    wait_for_iceberg_commits,
)

RATE_PER_WORKER = 100
SERVICES = (
    "wallet-generator", "wallet-db", "debezium", "redpanda", "flink-taskmanager", "clickhouse",
)  # fmt: skip
UTC_NOW = "SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')"


def workers_for(rate: float) -> int:
    return max(1, math.ceil(rate / RATE_PER_WORKER))


def source_reached(step: dict) -> bool:
    return step["achieved_tps"] >= 0.95 * step["target_tps"]


def keeps_up(step: dict) -> bool:
    """The pipeline kept up with what the source produced, whether or not the source reached
    its target."""
    return (
        step["p95_ms"] is not None
        and step["p95_ms"] < 5_000
        and step["peak_iceberg_lag_s"] <= 90
        and step["drain_s"] is not None
        and step["drain_s"] <= 120
    )


def parse_quantiles(value: str) -> list[float | None]:
    """ClickHouse prints quantiles() as '[1.5,2,3]'; NaN when there were no rows."""
    items = value.strip("[]").split(",")
    return [None if item in ("nan", "") else float(item) for item in items]


def latency_ms(start: str, end: str) -> tuple[int, list[float | None]]:
    """Rows and p50/p95/p99 latency of the transactions created in [start, end). A replayed
    transaction counts once, at its first arrival."""
    out = clickhouse(
        "SELECT count(), quantiles(0.5, 0.95, 0.99)(lat) FROM ("
        " SELECT txn_id, min(dateDiff('millisecond', created_at, ingested_at)) AS lat"
        " FROM wallet.transactions"
        f" WHERE created_at >= toDateTime64('{start}', 6, 'UTC')"
        f" AND created_at < toDateTime64('{end}', 6, 'UTC')"
        " GROUP BY txn_id)"
    )
    count, quantiles = out[0]
    return int(count), parse_quantiles(quantiles)


def iceberg_checkpoint_ms() -> int | None:
    jid = running_jobs().get("wallet-cdc-to-iceberg")
    if not jid:
        return None
    latest = http_json(f"{FLINK_REST}/jobs/{jid}/checkpoints")["latest"]["completed"]
    return latest["end_to_end_duration"] if latest else None


def run_step(rate: float, warmup: float, window: float) -> dict:
    workers = workers_for(rate)
    print(f"\n=== {rate:.0f} transactions/s with {workers} worker(s)", flush=True)
    generator(
        "recreate",
        env={
            "WALLET_TXN_PER_SECOND": str(rate),
            "WALLET_GENERATOR_WORKERS": str(workers),
            "WALLET_FRAUD_SCENARIOS_PER_HOUR": "0",
        },
    )
    time.sleep(warmup)
    lags = LagMonitor()
    start = psql(UTC_NOW)[0][0]
    cpu: dict[str, float] = {}
    end_at = time.monotonic() + window
    while time.monotonic() < end_at:
        lags.sample()
        if not cpu and time.monotonic() > end_at - window / 2:
            cpu = container_cpu()
        time.sleep(10)
    end = psql(UTC_NOW)[0][0]
    checkpoint_ms = iceberg_checkpoint_ms()

    # Stop the traffic. The drain time, until both sinks hold the last transaction, shows the
    # backlog the window left behind (Iceberg adds up to one 30 s commit interval).
    generator("stop")

    def drained() -> bool:
        lag = lags.sample()
        return all(
            lag.get(store) is not None and lag[store] < 1 for store in ("clickhouse", "iceberg")
        )

    drain_s = wait_for(drained, timeout=300)
    committed, seconds = psql(
        "SELECT count(*), extract(epoch FROM "
        f"'{end}'::timestamp - '{start}'::timestamp) FROM transactions "
        f"WHERE created_at >= '{start}'::timestamp AT TIME ZONE 'UTC' "
        f"AND created_at < '{end}'::timestamp AT TIME ZONE 'UTC'"
    )[0]
    rows, (p50, p95, p99) = latency_ms(start, end)
    step = {
        "target_tps": rate,
        "workers": workers,
        "achieved_tps": round(int(committed) / float(seconds), 1),
        "transactions": int(committed),
        "clickhouse_rows": rows,
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "peak_clickhouse_lag_s": round(lags.peak["clickhouse"], 1),
        "peak_iceberg_lag_s": round(lags.peak["iceberg"], 1),
        "peak_slot_lag_mb": round(lags.peak["slot_mb"], 1),
        "iceberg_checkpoint_ms": checkpoint_ms,
        "drain_s": drain_s,
        "cpu": {s: cpu.get(s) for s in SERVICES},
    }
    step["source_reached"] = source_reached(step)
    step["keeps_up"] = keeps_up(step)
    for key, value in step.items():
        print(f"  {key}: {value}", flush=True)
    return step


def table(steps: list[dict]) -> str:
    def ms(value) -> str:
        return "-" if value is None else f"{value / 1000:.1f}"

    def cpu(step: dict) -> str:
        return " / ".join(f"{step['cpu'].get(s) or 0:.0f}" for s in SERVICES)

    lines = [
        "| Target/s | Achieved/s | Latency to ClickHouse p50 / p95 / p99 (s) "
        "| Peak lag ClickHouse / Iceberg (s) | Peak slot lag | Drain after stop "
        "| CPU % (" + ", ".join(SERVICES) + ") | Pipeline kept up |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for s in steps:
        drain = "over 5 min" if s["drain_s"] is None else f"{s['drain_s']:.0f} s"
        achieved = f"{s['achieved_tps']:.0f}"
        if not source_reached(s):
            achieved += f" ({s['achieved_tps'] / s['target_tps']:.0%}, source limit)"
        lines.append(
            f"| {s['target_tps']:.0f} | {achieved} "
            f"| {ms(s['p50_ms'])} / {ms(s['p95_ms'])} / {ms(s['p99_ms'])} "
            f"| {s['peak_clickhouse_lag_s']:.0f} / {s['peak_iceberg_lag_s']:.0f} "
            f"| {s['peak_slot_lag_mb']:.0f} MB | {drain} | {cpu(s)} "
            f"| {'yes' if keeps_up(s) else 'no'} |"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rates", default="50,100,200,400,800", help="comma-separated, per second")
    parser.add_argument("--warmup", type=float, default=30, help="seconds before measuring")
    parser.add_argument("--window", type=float, default=120, help="seconds measured per step")
    args = parser.parse_args()
    if freshness()["clickhouse"] is None:
        raise SystemExit("ClickHouse is not reachable; start the stream profile first")
    steps = []
    try:
        for rate in (float(r) for r in args.rates.split(",")):
            steps.append(run_step(rate, args.warmup, args.window))
            # Let the Iceberg job commit what is left before the next step starts.
            wait_for_iceberg_commits(1, timeout=120)
    finally:
        generator("recreate")  # back to the settings in .env
    print("\n" + table(steps))


if __name__ == "__main__":
    main()
