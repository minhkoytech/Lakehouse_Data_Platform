"""Data-level metrics for Prometheus: how fresh the data is and how long it takes to arrive.

Process metrics say whether a component runs. They stayed green through the CDC stall the
failure drills found (benchmarks/streaming.md): every component reported RUNNING while no
data moved for 25 minutes. These metrics measure the data itself:

- data_latest_event_timestamp_seconds: the newest wallet transaction in Postgres (the source),
  ClickHouse and Iceberg. Recording rules turn the differences into lag
  (infra/prometheus/rules/).
- wallet_e2e_latency_seconds, wallet_e2e_transactions, wallet_e2e_slow_transactions: time
  from the Postgres commit to the ClickHouse row, for the transactions that arrived in the
  last 5 minutes.
- wallet_feed_rejected_messages_total: messages ClickHouse could not parse, per topic (its
  dead-letter table).
- iceberg_table_*: per table, from the REST catalog's metadata: last commit, records, data
  and delete files, snapshots kept.
- data_contract_checks, data_contract_last_run_timestamp_seconds: the latest data contract
  test of each contract and server (DAG data_contracts, lake.platform.data_contract_checks).

Every probe runs when Prometheus scrapes, and a store that fails does not hide the others
(data_probe_success). Iceberg metadata, up to a megabyte per streaming table, and the
contract results, which change hourly, are cached for two minutes.

Runs as the data-exporter service (profile obs) on port 9500.
"""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.request
from collections.abc import Callable, Iterator
from typing import Protocol

from prometheus_client import start_http_server
from prometheus_client.core import REGISTRY, CounterMetricFamily, GaugeMetricFamily
from prometheus_client.registry import Collector

log = logging.getLogger("data-exporter")

DATASET = "wallet.transactions"
SLOW_MS = 5_000
QUANTILES = ("0.5", "0.95", "0.99")
ICEBERG_CACHE_S = 120
CONTRACT_RESULTS = "lake.platform.data_contract_checks"
# Topics ClickHouse consumes. Their rejected-message counters start at 0, so the first
# rejected message is an increase Prometheus can see, not a new series.
FEED_TOPICS = ("wallet.analytics.transactions", "wallet.fraud.alerts")

# Iceberg snapshot summary keys -> metric suffix.
SUMMARY_TOTALS = {
    "total-records": "records",
    "total-data-files": "data_files",
    "total-delete-files": "delete_files",
    "total-equality-deletes": "equality_deletes",
    "total-files-size": "size_bytes",
}


def parse_quantiles(value: str) -> list[float | None]:
    """ClickHouse prints quantiles() as '[1.5,2,3]'; NaN when there were no rows."""
    items = value.strip("[]").split(",")
    return [None if item in ("nan", "") else float(item) for item in items]


def table_stats(metadata: dict) -> dict[str, float]:
    """Metrics of one Iceberg table from its metadata (a REST catalog loadTable response)."""
    snapshots = metadata.get("snapshots") or []
    stats: dict[str, float] = {"snapshots": len(snapshots)}
    current = metadata.get("current-snapshot-id")
    snapshot = next((s for s in snapshots if s.get("snapshot-id") == current), None)
    if snapshot is None:
        return stats  # created, never written
    stats["last_commit_timestamp_seconds"] = snapshot["timestamp-ms"] / 1000
    summary = snapshot.get("summary", {})
    for key, name in SUMMARY_TOTALS.items():
        if key in summary:
            stats[name] = float(summary[key])
    return stats


class Stores(Protocol):
    """What the collector reads; the real one queries the stack, tests pass a fake."""

    def postgres_latest(self) -> float | None: ...
    def clickhouse_latest(self) -> float | None: ...
    def iceberg_latest(self) -> float | None: ...
    def latency(self) -> tuple[int, int, list[float | None]]: ...
    def rejected_messages(self) -> dict[str, int]: ...
    def iceberg_tables(self) -> dict[tuple[str, str], dict[str, float]]: ...
    def contract_results(self) -> list[tuple[str, str, float, str, int]]: ...


class LiveStores:
    def __init__(self) -> None:
        self.clickhouse_url = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123")
        self.iceberg_uri = os.environ.get("ICEBERG_REST_URI", "http://iceberg-rest:8181")
        self._tables: dict[tuple[str, str], dict[str, float]] = {}
        self._tables_at = float("-inf")
        self._contracts: list[tuple[str, str, float, str, int]] = []
        self._contracts_at = float("-inf")

    # ------------------------------------------------------------------ stores
    def _clickhouse(self, sql: str) -> list[list[str]]:
        req = urllib.request.Request(
            self.clickhouse_url,
            data=f"{sql} FORMAT TSV".encode(),
            headers={
                "X-ClickHouse-User": os.environ.get("CLICKHOUSE_USER", "grafana"),
                "X-ClickHouse-Key": os.environ.get("CLICKHOUSE_PASSWORD", ""),
            },
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            text = resp.read().decode()
        return [line.split("\t") for line in text.splitlines() if line]

    def _trino(self, sql: str) -> list[tuple]:
        import trino

        conn = trino.dbapi.connect(
            host=os.environ.get("TRINO_HOST", "trino"),
            port=int(os.environ.get("TRINO_PORT", "8080")),
            user="data-exporter",
            catalog="lake",
            request_timeout=20,
        )
        try:
            cur = conn.cursor()
            cur.execute(sql)
            return cur.fetchall()
        finally:
            conn.close()

    def _iceberg(self, path: str) -> dict:
        with urllib.request.urlopen(f"{self.iceberg_uri}{path}", timeout=10) as resp:
            return json.load(resp)

    # ------------------------------------------------------------------ probes
    def postgres_latest(self) -> float | None:
        import psycopg

        with psycopg.connect(
            host=os.environ.get("WALLET_DB_HOST", "wallet-db"),
            dbname="wallet",
            user="monitoring",
            password=os.environ.get("MONITORING_DB_PASSWORD", ""),
            connect_timeout=5,
        ) as conn:
            # A SECURITY DEFINER function: the monitoring role cannot read the table itself.
            row = conn.execute(
                "SELECT extract(epoch FROM monitoring.latest_transaction_at())"
            ).fetchone()
        return float(row[0]) if row and row[0] is not None else None

    def clickhouse_latest(self) -> float | None:
        value = self._clickhouse(
            "SELECT toUnixTimestamp64Micro(max(created_at)) / 1e6 FROM wallet.transactions"
        )[0][0]
        return float(value) if value not in ("", "\\N", "0") else None

    def iceberg_latest(self) -> float | None:
        # The last hour first: file statistics let Trino skip older files. An Iceberg table
        # more than an hour behind falls back to a full scan, so the metric never vanishes
        # exactly when it matters.
        for where in ("WHERE created_at > current_timestamp - INTERVAL '1' HOUR", ""):
            row = self._trino(
                f"SELECT to_unixtime(max(created_at)) FROM wallet.transactions {where}"
            )
            if row and row[0][0] is not None:
                return float(row[0][0])
        return None

    def latency(self) -> tuple[int, int, list[float | None]]:
        # Each transaction counts once, when it first arrives: by arrival, not by creation,
        # so after an outage the whole backlog counts as late. (Selecting by created_at, an
        # outage longer than 5 minutes hid most of its late transactions from the SLO: the
        # alerting drills found it.) A replay is not a second arrival. Transactions more
        # than 6 hours late are not counted; ClickHouseDown and the lag alerts page long
        # before that.
        out = self._clickhouse(
            f"SELECT count(), countIf(lat > {SLOW_MS}), quantiles(0.5, 0.95, 0.99)(lat) FROM ("
            " SELECT txn_id, min(dateDiff('millisecond', created_at, ingested_at)) AS lat"
            " FROM wallet.transactions WHERE created_at >= now64(6) - INTERVAL 6 HOUR"
            " GROUP BY txn_id HAVING min(ingested_at) >= now64(3) - INTERVAL 5 MINUTE)"
        )
        total, slow, quantiles = out[0]
        return int(total), int(slow), parse_quantiles(quantiles)

    def rejected_messages(self) -> dict[str, int]:
        rows = self._clickhouse(
            "SELECT topic, count() FROM wallet.transactions_errors GROUP BY topic"
        )
        return dict.fromkeys(FEED_TOPICS, 0) | {topic: int(count) for topic, count in rows}

    def iceberg_tables(self) -> dict[tuple[str, str], dict[str, float]]:
        if time.monotonic() - self._tables_at < ICEBERG_CACHE_S:
            return self._tables
        tables = {}
        for (namespace,) in self._iceberg("/v1/namespaces")["namespaces"]:
            for ident in self._iceberg(f"/v1/namespaces/{namespace}/tables")["identifiers"]:
                name = ident["name"]
                meta = self._iceberg(f"/v1/namespaces/{namespace}/tables/{name}")["metadata"]
                tables[(namespace, name)] = table_stats(meta)
        self._tables, self._tables_at = tables, time.monotonic()
        return tables

    def contract_results(self) -> list[tuple[str, str, float, str, int]]:
        """(contract, server, finished at, result, checks) of the latest run of each pair."""
        if time.monotonic() - self._contracts_at < ICEBERG_CACHE_S:
            return self._contracts
        recent = "run_started_at > current_timestamp - INTERVAL '2' DAY"  # partition pruning
        try:
            rows = self._trino(
                f"WITH latest AS (SELECT contract_id, server,"
                f" max_by(run_id, run_finished_at) AS run_id FROM {CONTRACT_RESULTS}"
                f" WHERE {recent} GROUP BY 1, 2)"
                f" SELECT c.contract_id, c.server, to_unixtime(max(c.run_finished_at)),"
                f" c.result, count(*) FROM {CONTRACT_RESULTS} c JOIN latest USING (run_id)"
                f" WHERE c.{recent} GROUP BY 1, 2, 4"
            )
        except Exception as exc:
            if "does not exist" not in str(exc):
                raise
            rows = []  # the DAG has not run yet
        self._contracts = [(c, s, float(t), r, int(n)) for c, s, t, r, n in rows]
        self._contracts_at = time.monotonic()
        return self._contracts


class DataCollector(Collector):
    def __init__(self, stores: Stores) -> None:
        self.stores = stores

    def collect(self) -> Iterator:
        success = GaugeMetricFamily(
            "data_probe_success", "1 if the probe could query its store, else 0.", labels=["probe"]
        )
        duration = GaugeMetricFamily(
            "data_probe_duration_seconds", "How long the probe took.", labels=["probe"]
        )

        def probe(name: str, fn: Callable):
            start = time.monotonic()
            try:
                value = fn()
                success.add_metric([name], 1)
                return value
            except Exception as exc:  # one store down must not hide the others
                log.warning("probe %s failed: %s", name, exc)
                success.add_metric([name], 0)
                return None
            finally:
                duration.add_metric([name], time.monotonic() - start)

        latest = GaugeMetricFamily(
            "data_latest_event_timestamp_seconds",
            "Commit time of the newest transaction the store holds (Unix seconds).",
            labels=["dataset", "store"],
        )
        # The sinks before the source: the time the queries take can only overstate the lag,
        # never hide it.
        for store in ("clickhouse", "iceberg", "postgres"):
            value = probe(store, getattr(self.stores, f"{store}_latest"))
            if value is not None:
                latest.add_metric([DATASET, store], value)
        yield latest

        result = probe("latency", self.stores.latency)
        if result is not None:
            total, slow, quantiles = result
            yield GaugeMetricFamily(
                "wallet_e2e_transactions",
                "Transactions that reached ClickHouse in the last 5 minutes.",
                value=total,
            )
            yield GaugeMetricFamily(
                "wallet_e2e_slow_transactions",
                f"Of those, the ones that took more than {SLOW_MS / 1000:.0f} s.",
                value=slow,
            )
            latency = GaugeMetricFamily(
                "wallet_e2e_latency_seconds",
                "Postgres commit to ClickHouse row, transactions arrived in the last 5 minutes.",
                labels=["quantile"],
            )
            for q, ms in zip(QUANTILES, quantiles, strict=True):
                if ms is not None:
                    latency.add_metric([q], ms / 1000)
            yield latency

        rejected = probe("rejected_messages", self.stores.rejected_messages)
        if rejected is not None:
            family = CounterMetricFamily(
                "wallet_feed_rejected_messages",
                "Kafka messages ClickHouse could not parse (wallet.transactions_errors).",
                labels=["topic"],
            )
            for topic, count in sorted(rejected.items()):
                family.add_metric([topic], count)
            yield family

        tables = probe("iceberg_tables", self.stores.iceberg_tables)
        if tables is not None:
            families: dict[str, GaugeMetricFamily] = {}
            for (namespace, table), stats in sorted(tables.items()):
                for stat, value in stats.items():
                    if stat not in families:
                        families[stat] = GaugeMetricFamily(
                            f"iceberg_table_{stat}",
                            f"Iceberg table {stat.replace('_', ' ')}, current snapshot.",
                            labels=["namespace", "table"],
                        )
                    families[stat].add_metric([namespace, table], value)
            yield from families.values()

        contracts = probe("contracts", self.stores.contract_results)
        if contracts is not None:
            checks = GaugeMetricFamily(
                "data_contract_checks",
                "Checks of the latest data contract test, by result.",
                labels=["contract", "server", "result"],
            )
            last_run = GaugeMetricFamily(
                "data_contract_last_run_timestamp_seconds",
                "When the latest data contract test finished (Unix seconds).",
                labels=["contract", "server"],
            )
            finished: dict[tuple[str, str], float] = {}
            for contract, server, at, result, count in sorted(contracts):
                checks.add_metric([contract, server, result], count)
                finished[(contract, server)] = at
            for (contract, server), at in finished.items():
                last_run.add_metric([contract, server], at)
            yield checks
            yield last_run

        yield success
        yield duration


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    port = int(os.environ.get("PORT", "9500"))
    REGISTRY.register(DataCollector(LiveStores()))
    start_http_server(port)
    log.info("serving data metrics on :%d/metrics", port)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
