"""Iceberg maintenance: statement order, and which tables keep how many snapshots."""

from __future__ import annotations

import re
from pathlib import Path

from jobs.maintenance import (
    expire_statement,
    flink_commits_within_retention,
    is_streaming,
    session_properties,
    statements,
)

FLINK_ICEBERG_SQL = Path(__file__).resolve().parents[1] / "infra/flink/sql/wallet_to_iceberg.sql"


def test_statements_run_in_safe_order() -> None:
    sql = statements("silver.silver_events")
    assert [s.split("EXECUTE ")[1].split("(")[0] for s in sql] == [
        "optimize",
        "expire_snapshots",
        "remove_orphan_files",
    ]
    assert all(s.startswith("ALTER TABLE silver.silver_events") for s in sql)


def test_batch_tables_keep_a_week_streaming_tables_hours() -> None:
    assert "'7d'" in expire_statement("silver.silver_events")
    assert session_properties("silver.silver_events") == {}
    assert "'6h'" in expire_statement("wallet.transactions")
    # Trino's minimum is 7 days unless the session lowers it to the retention used.
    assert session_properties("wallet.transactions") == {"expire_snapshots_min_retention": "6h"}
    # Orphan clean-up stays at a week for every table: a file being written looks orphaned.
    assert all(
        "remove_orphan_files(retention_threshold => '7d')" in statements(t)[2]
        for t in ("silver.silver_events", "wallet.transactions")
    )


def test_every_flink_iceberg_table_counts_as_streaming() -> None:
    tables = re.findall(
        r"CREATE TABLE IF NOT EXISTS lake\.(\w+\.\w+)", FLINK_ICEBERG_SQL.read_text()
    )
    assert tables
    assert all(is_streaming(t) for t in tables)


def test_flink_iceberg_tables_delete_old_metadata_files() -> None:
    # Otherwise every 30-second commit leaves a metadata.json behind for good.
    ddl = FLINK_ICEBERG_SQL.read_text().split("CREATE TABLE IF NOT EXISTS")[1:]
    for table in ddl:
        assert "'write.metadata.delete-after-commit.enabled' = 'true'" in table
        assert "'write.metadata.previous-versions-max'" in table


def test_expiry_waits_for_flink_commits_within_the_retention() -> None:
    sql = flink_commits_within_retention("wallet.transactions")
    assert 'FROM wallet."transactions$snapshots"' in sql
    assert "element_at(summary, 'flink.job-id') IS NOT NULL" in sql
    assert "INTERVAL '6' HOUR" in sql
