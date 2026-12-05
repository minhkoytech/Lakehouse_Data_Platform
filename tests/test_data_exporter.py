"""Unit tests for the data exporter (observability/exporter.py), without the stack."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, generate_latest

from observability.exporter import DataCollector, parse_quantiles, table_stats

METADATA = {
    "current-snapshot-id": 2,
    "snapshots": [
        {"snapshot-id": 1, "timestamp-ms": 1_000_000, "summary": {"total-records": "5"}},
        {
            "snapshot-id": 2,
            "timestamp-ms": 1_796_463_884_594,
            "summary": {
                "operation": "overwrite",
                "total-records": "2484706",
                "total-data-files": "687",
                "total-delete-files": "1372",
                "total-equality-deletes": "1103703",
                "total-files-size": "115625122",
            },
        },
    ],
}


def test_table_stats_reads_the_current_snapshot() -> None:
    assert table_stats(METADATA) == {
        "snapshots": 2,
        "last_commit_timestamp_seconds": 1_796_463_884.594,
        "records": 2_484_706,
        "data_files": 687,
        "delete_files": 1372,
        "equality_deletes": 1_103_703,
        "size_bytes": 115_625_122,
    }


def test_table_stats_of_a_table_never_written() -> None:
    assert table_stats({"current-snapshot-id": None, "snapshots": []}) == {"snapshots": 0}


def test_parse_quantiles() -> None:
    assert parse_quantiles("[1137,1975.8,2302.8]") == [1137.0, 1975.8, 2302.8]
    assert parse_quantiles("[nan,nan,nan]") == [None, None, None]


class FakeStores:
    def __init__(self, broken: set[str] = frozenset()) -> None:
        self.broken = broken

    def _value(self, name: str, value):
        if name in self.broken:
            raise ConnectionError(f"{name} is down")
        return value

    def postgres_latest(self):
        return self._value("postgres", 1_000.0)

    def clickhouse_latest(self):
        return self._value("clickhouse", 998.5)

    def iceberg_latest(self):
        return self._value("iceberg", 970.0)

    def latency(self):
        return self._value("latency", (6000, 3, [1137.0, 1975.8, None]))

    def rejected_messages(self):
        return self._value("rejected_messages", {"wallet.analytics.transactions": 0})

    def iceberg_tables(self):
        return self._value("iceberg_tables", {("wallet", "transactions"): table_stats(METADATA)})

    def contract_results(self):
        return self._value(
            "contracts",
            [
                ("wallet-transactions", "source", 1_796_460_000.0, "passed", 40),
                ("wallet-transactions", "source", 1_796_460_000.0, "failed", 1),
            ],
        )


def scrape(stores) -> str:
    registry = CollectorRegistry()
    registry.register(DataCollector(stores))
    return generate_latest(registry).decode()


def test_every_probe_reported() -> None:
    text = scrape(FakeStores())
    store = 'data_latest_event_timestamp_seconds{dataset="wallet.transactions",store='
    assert f'{store}"postgres"}} 1000.0' in text
    assert f'{store}"clickhouse"}} 998.5' in text
    assert 'wallet_e2e_latency_seconds{quantile="0.95"} 1.9758' in text
    assert 'quantile="0.99"' not in text  # NaN from ClickHouse: no sample rather than NaN
    assert "wallet_e2e_slow_transactions 3.0" in text
    assert 'wallet_feed_rejected_messages_total{topic="wallet.analytics.transactions"} 0.0' in text
    assert 'iceberg_table_delete_files{namespace="wallet",table="transactions"} 1372.0' in text
    assert (
        'data_contract_checks{contract="wallet-transactions",result="failed",server="source"} 1.0'
        in text
    )
    assert (
        'data_contract_last_run_timestamp_seconds{contract="wallet-transactions",server="source"}'
        " 1.79646e+09" in text
    )
    assert text.count("data_probe_success{") == 7
    assert "} 0.0" not in text.split("data_probe_success")[1].split("# HELP")[0]


def test_a_store_that_is_down_does_not_hide_the_others() -> None:
    text = scrape(FakeStores(broken={"clickhouse", "iceberg_tables"}))
    assert 'data_probe_success{probe="clickhouse"} 0.0' in text
    assert 'data_probe_success{probe="iceberg_tables"} 0.0' in text
    assert 'store="clickhouse"' not in text  # no stale value: the lag cannot be computed
    assert 'store="postgres"' in text
    assert "iceberg_table_" not in text
    assert "wallet_e2e_latency_seconds" in text
