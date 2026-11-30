"""Data quality checks for one bronze hour, read through Trino like any downstream consumer."""

from __future__ import annotations

from datetime import datetime


def check_bronze_hour(hour: datetime, raw_lines: int, corrupt: int) -> None:
    """Raise if the bronze partition for `hour` does not match what was downloaded."""
    # TODO 1: Connect the way the smoke-test DAG does:
    #         trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]),
    #                             user="airflow", catalog="lake", schema="bronze")
    # TODO 2: Run one query over the hour, passing `hour` as a ? parameter:
    #           SELECT count(*), count(DISTINCT event_id), count_if(event_id IS NULL),
    #                  min(created_at), max(created_at)
    #           FROM gh_events WHERE ingest_hour = ?
    # TODO 3: Raise RuntimeError when
    #           rows + corrupt != raw_lines      -> rows lost or invented
    #           distinct event ids != rows       -> duplicates
    #           any null event_id
    #         and log a warning when created_at falls outside [hour, hour + 1h).
    raise NotImplementedError("check_bronze_hour: see the TODOs in jobs/gharchive/checks.py")
