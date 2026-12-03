"""Daily reconciliation of the e-wallet pipeline.

Postgres is the source of truth. For one UTC day of transactions it checks that
- the Iceberg mirror (lake.wallet, written by the Flink CDC job) has the same count and
  amount per transaction type and status;
- ClickHouse (wallet.transactions, fed by the analytics job) has the same for final statuses;
- the double-entry ledger holds, in Postgres and in Iceberg: every transaction's lines sum to
  zero, and every succeeded transaction has lines.

Every check becomes a row of lake.wallet_ops.daily_reconciliation (rewritten for the day on
each run). Any mismatch raises, so Airflow retries the run and then flags it.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import urllib.request
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

log = logging.getLogger(__name__)

FINAL_STATUSES = ("succeeded", "failed")
REPORT_TABLE = "lake.wallet_ops.daily_reconciliation"

# (txn_type, status) -> (count, total amount)
Summary = dict[tuple[str, str], tuple[int, Decimal]]


@dataclass(frozen=True)
class Check:
    target: str
    check: str
    txn_type: str | None
    status: str | None
    expected_count: int
    actual_count: int
    expected_amount: Decimal | None = None
    actual_amount: Decimal | None = None

    @property
    def matched(self) -> bool:
        return (
            self.expected_count == self.actual_count and self.expected_amount == self.actual_amount
        )


def compare(target: str, expected: Summary, actual: Summary, statuses=None) -> list[Check]:
    """One check per (txn_type, status) seen on either side; a missing side counts as zero."""
    keys = sorted(set(expected) | set(actual))
    if statuses:
        keys = [k for k in keys if k[1] in statuses]
    zero = (0, Decimal(0))
    return [
        Check(
            target,
            "transactions",
            txn_type,
            status,
            expected.get((txn_type, status), zero)[0],
            actual.get((txn_type, status), zero)[0],
            expected.get((txn_type, status), zero)[1],
            actual.get((txn_type, status), zero)[1],
        )
        for txn_type, status in keys
    ]


def invariant(target: str, name: str, violations: int) -> Check:
    """A check that expects zero violating rows."""
    return Check(target, name, None, None, 0, violations)


def day_bounds(day: date) -> tuple[datetime, datetime]:
    start = datetime.combine(day, time.min, tzinfo=UTC)
    return start, start + timedelta(days=1)


def sql_literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | Decimal):
        return str(value)
    if isinstance(value, date) and not isinstance(value, datetime):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.astimezone(UTC):%Y-%m-%d %H:%M:%S.%f} UTC'"
    return "'" + str(value).replace("'", "''") + "'"


# ---------------------------------------------------------------- sources


def postgres_conn():
    import psycopg2

    return psycopg2.connect(
        host=os.environ.get("WALLET_DB_HOST", "wallet-db"),
        dbname="wallet",
        user="wallet",
        password=os.environ["WALLET_DB_PASSWORD"],
    )


def trino_cursor():
    import trino

    conn = trino.dbapi.connect(
        host=os.environ["TRINO_HOST"],
        port=int(os.environ["TRINO_PORT"]),
        user="airflow",
        catalog="lake",
    )
    return conn.cursor()


def clickhouse_query(sql: str) -> list[list]:
    url = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123")
    token = base64.b64encode(f"wallet:{os.environ['CLICKHOUSE_PASSWORD']}".encode()).decode()
    req = urllib.request.Request(
        url,
        data=f"{sql} FORMAT JSONCompact".encode(),
        headers={"Authorization": f"Basic {token}"},
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read())["data"]


def to_summary(rows) -> Summary:
    return {(t, s): (int(c), Decimal(str(a))) for t, s, c, a in rows}


TXN_SUMMARY = (
    "SELECT txn_type, status, count(*), coalesce(sum(amount), 0) FROM {table} "
    "WHERE created_at >= {start} AND created_at < {end} GROUP BY txn_type, status"
)
UNBALANCED = (
    "SELECT count(*) FROM (SELECT l.txn_id FROM {ledger} l JOIN {txns} t ON t.txn_id = l.txn_id "
    "WHERE t.created_at >= {start} AND t.created_at < {end} "
    "GROUP BY l.txn_id HAVING sum(l.amount) <> 0) x"
)
SUCCEEDED_WITHOUT_LEDGER = (
    "SELECT count(*) FROM {txns} t WHERE t.status = 'succeeded' "
    "AND t.created_at >= {start} AND t.created_at < {end} "
    "AND NOT EXISTS (SELECT 1 FROM {ledger} l WHERE l.txn_id = t.txn_id)"
)


def run_checks(day: date) -> list[Check]:
    start, end = day_bounds(day)

    with postgres_conn() as conn, conn.cursor() as cur:
        bounds = {"start": "%(start)s", "end": "%(end)s"}
        params = {"start": start, "end": end}
        cur.execute(TXN_SUMMARY.format(table="transactions", **bounds), params)
        source = to_summary(cur.fetchall())
        cur.execute(
            UNBALANCED.format(ledger="ledger_entries", txns="transactions", **bounds), params
        )
        pg_unbalanced = cur.fetchone()[0]
        cur.execute(
            SUCCEEDED_WITHOUT_LEDGER.format(ledger="ledger_entries", txns="transactions", **bounds),
            params,
        )
        pg_missing_ledger = cur.fetchone()[0]

    cur = trino_cursor()
    literal = {"start": sql_literal(start), "end": sql_literal(end)}
    cur.execute(TXN_SUMMARY.format(table="wallet.transactions", **literal))
    iceberg = to_summary(cur.fetchall())
    cur.execute(
        UNBALANCED.format(ledger="wallet.ledger_entries", txns="wallet.transactions", **literal)
    )
    ice_unbalanced = cur.fetchone()[0]
    cur.execute(
        SUCCEEDED_WITHOUT_LEDGER.format(
            ledger="wallet.ledger_entries", txns="wallet.transactions", **literal
        )
    )
    ice_missing_ledger = cur.fetchone()[0]

    ch_bounds = {
        "start": f"toDateTime64('{start:%Y-%m-%d %H:%M:%S}', 6, 'UTC')",
        "end": f"toDateTime64('{end:%Y-%m-%d %H:%M:%S}', 6, 'UTC')",
    }
    clickhouse = to_summary(
        clickhouse_query(TXN_SUMMARY.format(table="wallet.transactions FINAL", **ch_bounds))
    )

    return [
        *compare("iceberg", source, iceberg),
        *compare("clickhouse", source, clickhouse, statuses=FINAL_STATUSES),
        invariant("postgres", "ledger_unbalanced_transactions", pg_unbalanced),
        invariant("postgres", "succeeded_without_ledger", pg_missing_ledger),
        invariant("iceberg", "ledger_unbalanced_transactions", ice_unbalanced),
        invariant("iceberg", "succeeded_without_ledger", ice_missing_ledger),
    ]


def write_report(day: date, checks: list[Check]) -> None:
    """Replace the day's rows in the Iceberg report table (idempotent)."""
    cur = trino_cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS lake.wallet_ops")
    cur.fetchall()
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {REPORT_TABLE} ("
        "report_date DATE, target VARCHAR, check_name VARCHAR, txn_type VARCHAR, "
        "status VARCHAR, expected_count BIGINT, actual_count BIGINT, "
        "expected_amount DECIMAL(38, 0), actual_amount DECIMAL(38, 0), matched BOOLEAN, "
        "checked_at TIMESTAMP(6) WITH TIME ZONE) WITH (partitioning = ARRAY['report_date'])"
    )
    cur.fetchall()
    cur.execute(f"DELETE FROM {REPORT_TABLE} WHERE report_date = {sql_literal(day)}")
    cur.fetchall()
    checked_at = datetime.now(UTC)
    rows = ",\n".join(
        "("
        + ", ".join(
            sql_literal(v)
            for v in (
                day,
                c.target,
                c.check,
                c.txn_type,
                c.status,
                c.expected_count,
                c.actual_count,
                c.expected_amount,
                c.actual_amount,
                c.matched,
                checked_at,
            )
        )
        + ")"
        for c in checks
    )
    cur.execute(f"INSERT INTO {REPORT_TABLE} VALUES\n{rows}")
    cur.fetchall()


def run_reconciliation(day: date) -> dict:
    checks = run_checks(day)
    write_report(day, checks)
    failed = [c for c in checks if not c.matched]
    for c in checks:
        log.info(
            "%s %s %s/%s: expected %s (%s), actual %s (%s)%s",
            c.target,
            c.check,
            c.txn_type,
            c.status,
            c.expected_count,
            c.expected_amount,
            c.actual_count,
            c.actual_amount,
            "" if c.matched else "  <-- MISMATCH",
        )
    summary = {
        "day": day.isoformat(),
        "source_transactions": sum(
            c.expected_count for c in checks if c.target == "iceberg" and c.check == "transactions"
        ),
        "checks": len(checks),
        "mismatches": len(failed),
    }
    if failed:
        raise RuntimeError(
            f"reconciliation failed for {day}: {len(failed)} of {len(checks)} "
            f"checks differ; see {REPORT_TABLE}"
        )
    return summary
