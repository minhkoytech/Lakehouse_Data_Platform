"""Create or update the Debezium connector, then wait until its task is RUNNING.

PUT /connectors/<name>/config is idempotent: running this again applies the file in
connectors/ without duplicating anything. Secrets are not in that file: it references
${env:DEBEZIUM_DB_PASSWORD}, which Kafka Connect resolves inside the worker.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

CONNECT_URL = os.environ.get("CONNECT_URL", "http://debezium:8083")
CONNECTORS_DIR = Path(__file__).resolve().parent / "connectors"


def request(method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"{CONNECT_URL}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read() or b"{}")


def wait_for(predicate, what: str, timeout: int = 300) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            if predicate():
                return
        except (urllib.error.URLError, ConnectionError, TimeoutError, KeyError):
            pass
        if time.monotonic() > deadline:
            sys.exit(f"timed out waiting for {what}")
        print(f"waiting for {what}...", flush=True)
        time.sleep(5)


def main() -> None:
    wait_for(lambda: "version" in request("GET", "/"), "Kafka Connect")
    for path in sorted(CONNECTORS_DIR.glob("*.json")):
        name = path.stem
        request("PUT", f"/connectors/{name}/config", json.loads(path.read_text()))
        print(f"applied connector {name}", flush=True)

        def running(name: str = name) -> bool:
            status = request("GET", f"/connectors/{name}/status")
            states = [status["connector"]["state"]] + [t["state"] for t in status["tasks"]]
            if "FAILED" in states:
                trace = next((t.get("trace", "") for t in status["tasks"] if t.get("trace")), "")
                sys.exit(f"connector {name} failed:\n{trace[:2000]}")
            return bool(status["tasks"]) and set(states) == {"RUNNING"}

        wait_for(running, f"connector {name} to run")
        print(f"connector {name} is RUNNING", flush=True)


if __name__ == "__main__":
    main()
