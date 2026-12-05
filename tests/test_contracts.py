"""The data contracts (contracts/*.odcs.yaml) against the code that produces and reads the data.

datacontract-cli tests a contract against data (in CI against the source DDL, hourly against
the live stores). These tests cover what it cannot see: the Flink jobs and the ClickHouse
tables, whose SQL declares the same fields. A producer must write exactly what the contract
promises, and a consumer may read only what it promises.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
FLINK_SQL = ROOT / "infra" / "flink" / "sql"
CLICKHOUSE_SQL = ROOT / "infra" / "clickhouse" / "initdb"


def contract(name: str) -> dict:
    return yaml.safe_load((ROOT / "contracts" / f"{name}.odcs.yaml").read_text(encoding="utf-8"))


def fields(contract: dict) -> list[str]:
    (schema,) = contract["schema"]
    return [prop["name"] for prop in schema["properties"]]


def custom_property(contract: dict, name: str) -> str:
    (schema,) = contract["schema"]
    return next(p["value"] for p in schema.get("customProperties", []) if p["property"] == name)


def table_definition(path: Path, table: str) -> tuple[list[str], str]:
    """Column names of `CREATE ... TABLE <table> (...)` and the text after its column list."""
    sql = re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
    match = re.search(
        rf"CREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?{re.escape(table)}\s*\(", sql
    )
    assert match, f"{table} not in {path.name}"
    depth, start = 1, match.end()
    for end in range(start, len(sql)):
        depth += {"(": 1, ")": -1}.get(sql[end], 0)
        if depth == 0:
            break
    parts, depth, current = [], 0, ""
    for char in sql[start:end]:  # split on the commas between columns, not inside types
        depth += {"(": 1, ")": -1}.get(char, 0)
        if char == "," and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += char
    parts.append(current)
    # Skip computed columns (`event_time AS ...`): they are derived, not read.
    names = [p.split()[0] for p in parts if p.strip() and p.split()[1:2] != ["AS"]]
    columns = [n for n in names if n.upper() not in {"PRIMARY", "WATERMARK", "CONSTRAINT"}]
    return columns, sql[end : end + 800]


def test_flink_writes_exactly_the_feed_contract() -> None:
    feed = contract("wallet_analytics_feed")
    columns, options = table_definition(
        FLINK_SQL / "wallet_analytics_feed.sql", "feed_transactions"
    )
    assert columns == fields(feed)
    assert f"'topic' = '{custom_property(feed, 'kafkaTopic')}'" in options


def test_clickhouse_reads_exactly_the_feed_contract() -> None:
    feed = contract("wallet_analytics_feed")
    columns, settings = table_definition(
        CLICKHOUSE_SQL / "01-wallet.sql", "wallet.transactions_queue"
    )
    assert columns == fields(feed)
    assert f"kafka_topic_list = '{custom_property(feed, 'kafkaTopic')}'" in settings
    # The table the contract's server points at stores every field (plus its own columns).
    stored, _ = table_definition(CLICKHOUSE_SQL / "01-wallet.sql", "wallet.transactions")
    assert set(fields(feed)) <= set(stored)


def test_the_fraud_rules_read_only_promised_fields() -> None:
    columns, options = table_definition(FLINK_SQL / "wallet_fraud_alerts.sql", "feed")
    assert "'topic' = 'wallet.analytics.transactions'" in options
    assert set(columns) <= set(fields(contract("wallet_analytics_feed")))


def test_cdc_consumers_read_only_promised_fields() -> None:
    promised = set(fields(contract("wallet_transactions")))
    for path, table in [
        (FLINK_SQL / "wallet_to_iceberg.sql", "src_transactions"),
        (FLINK_SQL / "wallet_analytics_feed.sql", "src_transactions"),
    ]:
        columns, _ = table_definition(path, table)
        assert set(columns) <= promised, (path.name, set(columns) - promised)


def test_the_lake_copy_has_every_promised_field() -> None:
    # The contract's `lake` server is the Iceberg table the CDC job creates.
    columns, _ = table_definition(FLINK_SQL / "wallet_to_iceberg.sql", "lake.wallet.transactions")
    assert columns == fields(contract("wallet_transactions"))


def test_contracts_are_versioned_and_owned() -> None:
    for path in (ROOT / "contracts").glob("*.odcs.yaml"):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert doc["apiVersion"] == "v3.2.0", path.name
        assert re.fullmatch(r"\d+\.\d+\.\d+", doc["version"]), path.name
        assert doc["id"] == path.name.removesuffix(".odcs.yaml").replace("_", "-")
        assert doc["team"]["name"] and doc["status"] == "active"
