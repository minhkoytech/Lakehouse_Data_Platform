"""The maintenance statements must compact first, then expire, then remove orphans."""

from __future__ import annotations

from jobs.maintenance import statements


def test_statements_run_in_safe_order() -> None:
    sql = statements("silver.silver_events")
    assert [s.split("EXECUTE ")[1].split("(")[0] for s in sql] == [
        "optimize",
        "expire_snapshots",
        "remove_orphan_files",
    ]
    assert all(s.startswith("ALTER TABLE silver.silver_events") for s in sql)
