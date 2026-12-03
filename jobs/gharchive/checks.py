"""Data quality checks for one bronze hour, read through Trino like any downstream consumer."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

log = logging.getLogger(__name__)

HOUR_QUERY = """
SELECT
    count(*),
    count(DISTINCT event_id),
    count_if(event_id IS NULL),
    count_if(created_at < ? OR created_at >= ?)
FROM gh_events
WHERE ingest_hour = ?
"""


def evaluate(
    hour: datetime, raw_lines: int, corrupt: int, duplicates: int, result: tuple
) -> list[str]:
    """Return the list of failed checks (empty when the hour is healthy).

    Every line of the raw file must be accounted for: written to bronze, rejected as corrupt
    JSON, or dropped as a repeated copy of an event already in the file.
    """
    rows, distinct_ids, null_ids, outside_hour = result
    failures = []
    if rows + corrupt + duplicates != raw_lines:
        failures.append(
            f"row count: bronze {rows} + corrupt {corrupt} + duplicates {duplicates}"
            f" != raw lines {raw_lines}"
        )
    if duplicates:
        log.warning("%s repeated events in the raw file were dropped", duplicates)
    if distinct_ids != rows:
        failures.append(f"duplicates: {rows - distinct_ids} repeated event_id")
    if null_ids:
        failures.append(f"null event_id: {null_ids} rows")
    if outside_hour:
        # GH Archive files can hold a few events from a neighbouring hour; warn, don't fail.
        log.warning("%s events created outside %s", outside_hour, hour.isoformat())
    return failures


def check_bronze_hour(hour: datetime, raw_lines: int, corrupt: int, duplicates: int = 0) -> None:
    """Raise if the bronze partition for `hour` does not match what was downloaded."""
    import trino

    conn = trino.dbapi.connect(
        host=os.environ["TRINO_HOST"],
        port=int(os.environ["TRINO_PORT"]),
        user="airflow",
        catalog="lake",
        schema="bronze",
    )
    cur = conn.cursor()
    cur.execute(HOUR_QUERY, [hour, hour + timedelta(hours=1), hour])
    result = cur.fetchone()
    log.info("bronze %s: rows, distinct ids, null ids, outside hour = %s", hour, result)

    failures = evaluate(hour, raw_lines, corrupt, duplicates, result)
    if failures:
        raise RuntimeError(f"bronze checks failed for {hour.isoformat()}: " + "; ".join(failures))
