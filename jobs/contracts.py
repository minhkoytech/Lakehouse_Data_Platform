"""Run the data contract tests against the live stores and keep every result in the lakehouse.

datacontract-cli (in its own virtualenv in the Airflow image) tests one contract on one
server and writes its result as JSON. Each check becomes a row of
lake.platform.data_contract_checks; the data exporter reads the latest run per contract and
server, and Prometheus alerts on failed checks (DataContractViolated).
"""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from datetime import datetime
from pathlib import Path

from jobs.reconciliation import sql_literal, trino_cursor

RESULTS_TABLE = "lake.platform.data_contract_checks"
CONTRACTS_DIR = Path(os.environ.get("CONTRACTS_DIR", "/opt/platform/contracts"))
DATACONTRACT = os.environ.get(
    "DATACONTRACT_BIN", "/home/airflow/datacontract-venv/bin/datacontract"
)

COLUMNS = {
    "run_id": "VARCHAR",
    "contract_id": "VARCHAR",
    "contract_version": "VARCHAR",
    "server": "VARCHAR",
    "run_started_at": "TIMESTAMP(6) WITH TIME ZONE",
    "run_finished_at": "TIMESTAMP(6) WITH TIME ZONE",
    "check_key": "VARCHAR",
    "check_name": "VARCHAR",
    "category": "VARCHAR",
    "dimension": "VARCHAR",
    "field": "VARCHAR",
    "result": "VARCHAR",
    "reason": "VARCHAR",
}


def run_test(contract: str, server: str) -> dict:
    """The JSON result of `datacontract test`; the check results, not the exit code, decide."""
    path = CONTRACTS_DIR / f"{contract}.odcs.yaml"
    with tempfile.TemporaryDirectory() as tmp:
        output = Path(tmp) / "result.json"
        cmd = [DATACONTRACT, "test", str(path), "--server", server]
        cmd += ["--output", str(output), "--output-format", "json"]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
        if not output.exists():  # crashed before testing: no result to keep
            raise RuntimeError(
                f"datacontract failed:\n{proc.stdout[-3000:]}\n{proc.stderr[-3000:]}"
            )
        return json.loads(output.read_text(encoding="utf-8"))


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def to_rows(result: dict) -> list[dict]:
    run = {
        "run_id": result["runId"],
        "contract_id": result["dataContractId"],
        "contract_version": result["dataContractVersion"],
        "server": result["server"],
        "run_started_at": parse_time(result["timestampStart"]),
        "run_finished_at": parse_time(result["timestampEnd"]),
    }
    return [
        {
            **run,
            "check_key": check["key"],
            "check_name": check["name"],
            "category": check.get("category"),
            "dimension": check.get("dimension"),
            "field": check.get("field"),
            "result": check["result"],
            "reason": (check.get("reason") or "")[:1000] or None,
        }
        for check in result["checks"]
    ]


def write_results(rows: list[dict]) -> None:
    cur = trino_cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS lake.platform")
    cur.fetchall()
    columns = ",\n    ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {RESULTS_TABLE} (\n    {columns}\n)"
        " WITH (partitioning = ARRAY['day(run_started_at)'])"
    )
    cur.fetchall()
    values = ",\n".join(
        "(" + ", ".join(sql_literal(row[name]) for name in COLUMNS) + ")" for row in rows
    )
    cur.execute(f"INSERT INTO {RESULTS_TABLE} VALUES\n{values}")
    cur.fetchall()


def check_contract(contract: str, server: str) -> dict:
    """Test, store the results, then fail if a check failed (after storing them)."""
    result = run_test(contract, server)
    rows = to_rows(result)
    write_results(rows)
    counts = {}
    for row in rows:
        counts[row["result"]] = counts.get(row["result"], 0) + 1
    failed = [
        f"{r['check_name']}: {r['reason']}" for r in rows if r["result"] in ("failed", "error")
    ]
    if failed:
        raise ValueError(
            f"{contract} on {server}: {len(failed)} checks failed\n" + "\n".join(failed)
        )
    return counts
