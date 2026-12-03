"""Iceberg table maintenance through Trino: compaction and snapshot clean-up."""

from __future__ import annotations

import logging
import os

log = logging.getLogger(__name__)

RETENTION = "7d"


def statements(table: str) -> list[str]:
    """The maintenance statements for one table, in the order they must run."""
    return [
        f"ALTER TABLE {table} EXECUTE optimize",
        f"ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold => '{RETENTION}')",
        f"ALTER TABLE {table} EXECUTE remove_orphan_files(retention_threshold => '{RETENTION}')",
    ]


def file_counts(cur, table: str) -> dict:
    schema, name = table.split(".")
    cur.execute(f'SELECT content, count(*) FROM {schema}."{name}$files" GROUP BY content')
    by_content = dict(cur.fetchall())
    return {
        "data_files": by_content.get(0, 0),
        "delete_files": sum(by_content.values()) - by_content.get(0, 0),
    }


def maintain_table(table: str) -> dict:
    """Compact one table and expire old snapshots; return file counts before and after."""
    import trino

    conn = trino.dbapi.connect(
        host=os.environ["TRINO_HOST"],
        port=int(os.environ["TRINO_PORT"]),
        user="airflow",
        catalog="lake",
    )
    cur = conn.cursor()
    schema, name = table.split(".")
    cur.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, name],
    )
    if cur.fetchone()[0] == 0:
        # e.g. lake.wallet.* exists only once the streaming profile has run.
        log.info("%s does not exist; skipped", table)
        return {"table": table, "skipped": True}
    before = file_counts(cur, table)
    for sql in statements(table):
        log.info("%s", sql)
        cur.execute(sql)
        cur.fetchall()
    after = file_counts(cur, table)
    log.info("%s: %s -> %s", table, before, after)
    return {"table": table, "before": before, "after": after}
