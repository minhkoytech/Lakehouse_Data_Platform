"""Iceberg table maintenance through Trino: compaction and snapshot clean-up.

Batch tables keep a week of snapshots, for time travel. Streaming tables (`lake.wallet.*`,
written by Flink on every 30-second checkpoint) cannot: they gain 2,880 snapshots a day,
and every commit rewrites a metadata.json that lists all of them. With 7 days kept, each
commit would write a file of about 20 MB, and every Trino query would read one. They keep
6 hours, expired every hour (DAG `iceberg_snapshot_expiry`).
"""

from __future__ import annotations

import logging
import os

log = logging.getLogger(__name__)

BATCH_RETENTION = "7d"
STREAMING_RETENTION = "6h"
STREAMING_SCHEMAS = {"wallet"}
# Orphan files are files no snapshot references, such as the output of a failed write. One
# still being written looks the same, so only week-old ones are removed.
ORPHAN_RETENTION = "7d"


def is_streaming(table: str) -> bool:
    return table.split(".")[0] in STREAMING_SCHEMAS


def retention(table: str) -> str:
    return STREAMING_RETENTION if is_streaming(table) else BATCH_RETENTION


def session_properties(table: str) -> dict[str, str]:
    """Trino refuses retentions under 7 days unless the session lowers its minimum."""
    if is_streaming(table):
        return {"expire_snapshots_min_retention": STREAMING_RETENTION}
    return {}


def expire_statement(table: str) -> str:
    return (
        f"ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold => '{retention(table)}')"
    )


def statements(table: str) -> list[str]:
    """The maintenance statements for one table, in the order they must run."""
    return [
        f"ALTER TABLE {table} EXECUTE optimize",
        expire_statement(table),
        f"ALTER TABLE {table} EXECUTE remove_orphan_files"
        f"(retention_threshold => '{ORPHAN_RETENTION}')",
    ]


def flink_commits_within_retention(table: str) -> str:
    """How many snapshots the Flink job committed inside the retention window.

    A restored Flink job looks for its own newest commit in the table's snapshots to know
    which checkpoints are already committed. Expire that snapshot while the job is stopped,
    and on restore it commits its last checkpoint's files a second time, which can bring
    back rows updated since. So expiry waits while the writer is stopped.
    """
    schema, name = table.split(".")
    hours = int(STREAMING_RETENTION.removesuffix("h"))
    return (
        f'SELECT count(*) FROM {schema}."{name}$snapshots"'
        " WHERE element_at(summary, 'flink.job-id') IS NOT NULL"
        f" AND committed_at > current_timestamp - INTERVAL '{hours}' HOUR"
    )


def file_counts(cur, table: str) -> dict:
    schema, name = table.split(".")
    cur.execute(f'SELECT content, count(*) FROM {schema}."{name}$files" GROUP BY content')
    by_content = dict(cur.fetchall())
    return {
        "data_files": by_content.get(0, 0),
        "delete_files": sum(by_content.values()) - by_content.get(0, 0),
    }


def snapshot_count(cur, table: str) -> int:
    schema, name = table.split(".")
    cur.execute(f'SELECT count(*) FROM {schema}."{name}$snapshots"')
    return cur.fetchone()[0]


def connect(table: str):
    import trino

    conn = trino.dbapi.connect(
        host=os.environ["TRINO_HOST"],
        port=int(os.environ["TRINO_PORT"]),
        user="airflow",
        catalog="lake",
        session_properties={f"lake.{k}": v for k, v in session_properties(table).items()},
    )
    return conn.cursor()


def exists(cur, table: str) -> bool:
    schema, name = table.split(".")
    cur.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, name],
    )
    return cur.fetchone()[0] > 0


def run(cur, sql: str) -> None:
    log.info("%s", sql)
    cur.execute(sql)
    cur.fetchall()


def safe_to_expire(cur, table: str) -> bool:
    if not is_streaming(table):
        return True
    cur.execute(flink_commits_within_retention(table))
    if cur.fetchone()[0] > 0:
        return True
    log.warning("%s: no Flink commit in %s; expiry waits", table, STREAMING_RETENTION)
    return False


def maintain_table(table: str) -> dict:
    """Compact one table and expire old snapshots; return file counts before and after."""
    cur = connect(table)
    if not exists(cur, table):
        # e.g. lake.wallet.* exists only once the streaming profile has run.
        log.info("%s does not exist; skipped", table)
        return {"table": table, "skipped": True}
    before = file_counts(cur, table)
    optimize, expire, orphans = statements(table)
    run(cur, optimize)
    if safe_to_expire(cur, table):
        run(cur, expire)
    run(cur, orphans)
    after = file_counts(cur, table)
    log.info("%s: %s -> %s", table, before, after)
    return {"table": table, "before": before, "after": after}


def expire_table(table: str) -> dict:
    """Expire a streaming table's snapshots older than its retention, if that is safe."""
    cur = connect(table)
    if not exists(cur, table) or not safe_to_expire(cur, table):
        return {"table": table, "skipped": True}
    before = snapshot_count(cur, table)
    run(cur, expire_statement(table))
    after = snapshot_count(cur, table)
    log.info("%s: %d -> %d snapshots", table, before, after)
    return {"table": table, "snapshots_before": before, "snapshots_after": after}
