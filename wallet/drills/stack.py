"""Access to the running stack for the failure drills and the load test.

Runs on the host, next to Docker Compose, with the standard library only. Queries go through
`docker compose exec`, so secrets stay inside the containers' environment.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
import urllib.request
from datetime import UTC, datetime

COMPOSE = ["docker", "compose", "--profile", "batch", "--profile", "stream"]
FLINK_REST = "http://localhost:8082"
CONNECT_REST = "http://localhost:8083"
FLINK_JOBS = ("wallet-cdc-to-iceberg", "wallet-analytics-feed", "wallet-fraud-alerts")


def compose(*args: str, input: str | None = None, env: dict | None = None) -> str:
    result = subprocess.run(
        [*COMPOSE, *args],
        input=input,
        capture_output=True,
        text=True,
        encoding="utf-8",
        env={**os.environ, **env} if env else None,
    )
    if result.returncode:
        raise RuntimeError(f"docker compose {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout


def rows(output: str) -> list[list[str]]:
    return [line.split("\t") for line in output.splitlines() if line]


def psql(sql: str) -> list[list[str]]:
    return rows(
        compose(
            "exec", "-T", "wallet-db", "psql", "-U", "wallet", "-d", "wallet", "-At", "-F", "\t",
            input=sql,
        )
    )  # fmt: skip


def clickhouse(sql: str) -> list[list[str]]:
    login = 'clickhouse client --user wallet --password "$CLICKHOUSE_PASSWORD" --format TSV'
    return rows(compose("exec", "-T", "clickhouse", "sh", "-c", login, input=sql))


def trino(sql: str) -> list[list[str]]:
    output = compose("exec", "-T", "trino", "trino", "--output-format", "TSV", input=sql)
    return rows(output)


def http_json(url: str, method: str = "GET"):
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        body = resp.read()
    return json.loads(body) if body else None


def running_jobs() -> dict[str, str]:
    """Flink job name -> job id, for running jobs."""
    jobs = http_json(f"{FLINK_REST}/jobs/overview")["jobs"]
    return {j["name"]: j["jid"] for j in jobs if j["state"] == "RUNNING"}


def job_restarts(jid: str) -> int:
    metrics = http_json(f"{FLINK_REST}/jobs/{jid}/metrics?get=numRestarts")
    return int(float(metrics[0]["value"])) if metrics else 0


def completed_checkpoints(jid: str) -> int:
    return http_json(f"{FLINK_REST}/jobs/{jid}/checkpoints")["counts"]["completed"]


def wait_for_iceberg_commits(count: int, timeout: float = 180) -> None:
    """Wait until the CDC job has completed `count` more checkpoints (Iceberg commits)."""
    jid = running_jobs()["wallet-cdc-to-iceberg"]
    target = completed_checkpoints(jid) + count
    wait_for(lambda: completed_checkpoints(jid) >= target, timeout=timeout)


def connector_state() -> str:
    """'RUNNING' when the Debezium connector and its task run, else what is wrong."""
    try:
        status = http_json(f"{CONNECT_REST}/connectors/wallet-cdc/status")
    except OSError as exc:
        return f"unreachable ({exc.__class__.__name__})"
    states = {status["connector"]["state"]} | {t["state"] for t in status["tasks"]}
    return "RUNNING" if states == {"RUNNING"} else "/".join(sorted(states))


def liveness_restarts(since: str) -> int:
    """How often Debezium's liveness probe (infra/debezium/liveness.sh) restarted the Kafka
    Connect worker since `since`, an RFC 3339 time."""
    return compose("logs", "--since", since, "debezium").count("restarting the worker")


def utc_now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def epoch(value: str) -> float | None:
    return float(value) if value not in ("", "\\N", "NULL") else None


def freshness() -> dict[str, float | None]:
    """Seconds by which ClickHouse and Iceberg trail the newest Postgres transaction.

    None when a store cannot be queried (it is down). The sinks are read before Postgres, so the
    time the queries take can only overstate the lag, never hide it.
    """
    probes = {
        "clickhouse": lambda: clickhouse(
            "SELECT toUnixTimestamp64Micro(max(created_at)) / 1e6 FROM wallet.transactions"
        ),
        "iceberg": lambda: trino(
            "SELECT to_unixtime(max(created_at)) FROM lake.wallet.transactions"
        ),
    }
    latest: dict[str, float | None] = {}
    for store, probe in probes.items():
        try:
            latest[store] = epoch(probe()[0][0])
        except RuntimeError:
            latest[store] = None
    pg = epoch(psql("SELECT extract(epoch FROM max(created_at)) FROM transactions")[0][0])
    return {
        store: round(pg - value, 1) if pg and value else None for store, value in latest.items()
    }


class LagMonitor:
    """Samples how far the sinks and the replication slot trail Postgres; keeps the peaks."""

    def __init__(self) -> None:
        self.peak = {"clickhouse": 0.0, "iceberg": 0.0, "slot_mb": 0.0}

    def sample(self) -> dict[str, float | None]:
        try:
            lags = freshness()
            self.peak["slot_mb"] = max(self.peak["slot_mb"], slot_lag_bytes() / 2**20)
        except RuntimeError:
            return {}  # the source database itself is down
        for store, lag in lags.items():
            if lag is not None:
                self.peak[store] = max(self.peak[store], lag)
        return lags


def slot_lag_bytes() -> int:
    """WAL the Debezium replication slot has not confirmed yet."""
    out = psql(
        "SELECT coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn), 0)::bigint "
        "FROM pg_replication_slots WHERE slot_name = 'wallet_cdc'"
    )
    return int(out[0][0]) if out else 0


def parse_total_lag(rpk_output: str) -> int | None:
    match = re.search(r"^TOTAL-LAG\s+(\d+)", rpk_output, re.MULTILINE)
    return int(match.group(1)) if match else None


def consumer_lag(group: str) -> int | None:
    """Messages behind the end of the log. Flink commits offsets only on checkpoints, so its
    groups always show up to one checkpoint interval of lag."""
    try:
        return parse_total_lag(compose("exec", "-T", "redpanda", "rpk", "group", "describe", group))
    except RuntimeError:
        return None


def container_cpu() -> dict[str, float]:
    """CPU % per Compose service, one `docker stats` sample (100% = one core)."""
    out = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    cpu = {}
    for name, perc in rows(out):
        service = re.sub(r"^lakehouse-platform-(.+)-\d+$", r"\1", name)
        cpu[service] = float(perc.rstrip("%"))
    return cpu


RECONCILE = """
import json, sys
from datetime import date
from jobs.reconciliation import run_checks
checks = run_checks(date.fromisoformat(sys.argv[1]))
print(json.dumps({"checks": len(checks), "mismatches": [
    {"target": c.target, "check": c.check, "txn_type": c.txn_type, "status": c.status,
     "expected": c.expected_count, "actual": c.actual_count}
    for c in checks if not c.matched]}))
"""


def reconcile(day: str | None = None) -> dict:
    """The daily reconciliation's checks for `day` (UTC, default today), run in Airflow's
    image. Needs the batch profile (Airflow) up."""
    day = day or datetime.now(UTC).date().isoformat()
    out = compose("exec", "-T", "airflow-scheduler", "python", "-", day, input=RECONCILE)
    return json.loads(out.strip().splitlines()[-1])


def wait_for(condition, timeout: float, interval: float = 5.0) -> float | None:
    """Poll until condition() is true; seconds it took, or None on timeout."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        try:
            if condition():
                return round(time.monotonic() - start, 1)
        except (RuntimeError, OSError):
            pass
        time.sleep(interval)
    return None


def generator(state: str, env: dict | None = None) -> None:
    """Start, stop or recreate (with new settings) the traffic generator."""
    if state == "recreate":
        compose("up", "-d", "--force-recreate", "wallet-generator", env=env)
    else:
        compose(state, "wallet-generator")
