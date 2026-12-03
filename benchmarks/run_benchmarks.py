"""Query benchmarks for the lakehouse, run through Trino.

Each query runs several times; the report keeps the median wall time and Trino's own
statistics (bytes read from storage, peak memory). Table layout (data files, delete files,
snapshots) is recorded too, because compaction and sorting change it.

    python benchmarks/run_benchmarks.py --label before --day 2024-11-29

Results go to benchmarks/results/<label>.json and a Markdown table on stdout.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from datetime import date
from pathlib import Path

import trino

RESULTS_DIR = Path(__file__).resolve().parent / "results"
LAYOUT_TABLES = ["silver.silver_events", "gold.gold_repo_daily_activity"]


def queries(day: str, repo_id: int) -> dict[str, str]:
    """Typical reads: a dashboard query on gold, the same answer from silver, a point lookup,
    a one-day scan that partition pruning should cut, and a full scan for contrast."""
    return {
        "gold_top_repos_day": f"""
            SELECT repo_id, stars FROM gold.gold_repo_daily_activity
            WHERE event_date = DATE '{day}' ORDER BY stars DESC LIMIT 10""",
        "silver_top_repos_day": f"""
            SELECT repo_id, count(*) AS stars FROM silver.silver_events
            WHERE event_date = DATE '{day}' AND event_type = 'WatchEvent'
            GROUP BY repo_id ORDER BY stars DESC LIMIT 10""",
        "silver_repo_lookup": f"""
            SELECT event_type, count(*) FROM silver.silver_events
            WHERE repo_id = {repo_id} GROUP BY event_type""",
        "silver_day_by_type": f"""
            SELECT event_type, count(*) FROM silver.silver_events
            WHERE created_at >= TIMESTAMP '{day} 00:00:00 UTC'
              AND created_at < TIMESTAMP '{day} 00:00:00 UTC' + INTERVAL '1' DAY
            GROUP BY event_type""",
        "silver_all_by_type": """
            SELECT event_type, count(*) FROM silver.silver_events GROUP BY event_type""",
    }


def connect() -> trino.dbapi.Connection:
    return trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8090")),
        user="benchmark",
        catalog="lake",
    )


def run(conn: trino.dbapi.Connection, sql: str) -> tuple[list, dict, float]:
    cur = conn.cursor()
    start = time.perf_counter()
    cur.execute(sql)
    rows = cur.fetchall()
    return rows, cur.stats, time.perf_counter() - start


def busiest_repo(conn: trino.dbapi.Connection, day: str) -> int:
    rows, _, _ = run(
        conn,
        f"""SELECT repo_id FROM gold.gold_repo_daily_activity
            WHERE event_date = DATE '{day}' ORDER BY events DESC LIMIT 1""",
    )
    return rows[0][0]


def layout(conn: trino.dbapi.Connection, table: str) -> dict:
    schema, name = table.split(".")
    files, _, _ = run(
        conn,
        f"""SELECT content, count(*), sum(file_size_in_bytes)
            FROM {schema}."{name}$files" GROUP BY content""",
    )
    by_content = {row[0]: (row[1], row[2]) for row in files}
    snapshots, _, _ = run(conn, f'SELECT count(*) FROM {schema}."{name}$snapshots"')
    data_files, data_bytes = by_content.get(0, (0, 0))
    return {
        "data_files": data_files,
        "data_mb": round(data_bytes / 1e6, 1),
        "avg_file_mb": round(data_bytes / data_files / 1e6, 2) if data_files else 0,
        "delete_files": sum(count for content, (count, _) in by_content.items() if content),
        "snapshots": snapshots[0][0],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--label", required=True, help="name of this measurement")
    parser.add_argument("--day", default="2024-11-29", type=date.fromisoformat)
    parser.add_argument("--runs", default=3, type=int, help="timed runs per query")
    args = parser.parse_args()
    day = args.day.isoformat()

    conn = connect()
    repo_id = busiest_repo(conn, day)
    result = {"label": args.label, "day": day, "repo_id": repo_id, "queries": {}, "layout": {}}

    for name, sql in queries(day, repo_id).items():
        run(conn, sql)  # warm-up: metadata and file footers cached like in steady use
        timings, stats = [], {}
        for _ in range(args.runs):
            _, stats, seconds = run(conn, sql)
            timings.append(seconds)
        result["queries"][name] = {
            "median_s": round(statistics.median(timings), 3),
            "input_mb": round(stats.get("physicalInputBytes", 0) / 1e6, 1),
            "rows_read": stats.get("processedRows", 0),
            "peak_memory_mb": round(stats.get("peakMemoryBytes", 0) / 1e6, 1),
            "splits": stats.get("totalSplits", 0),
        }
    for table in LAYOUT_TABLES:
        result["layout"][table] = layout(conn, table)

    RESULTS_DIR.mkdir(exist_ok=True)
    (RESULTS_DIR / f"{args.label}.json").write_text(
        json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n"
    )

    print(f"## {args.label} ({day}, lookup repo_id {repo_id})\n")
    print("| Query | Median s | Read MB | Rows read | Peak MB | Splits |")
    print("|---|---|---|---|---|---|")
    for name, q in result["queries"].items():
        print(
            f"| {name} | {q['median_s']} | {q['input_mb']} | {q['rows_read']:,} "
            f"| {q['peak_memory_mb']} | {q['splits']} |"
        )
    print("\n| Table | Data files | Data MB | Avg file MB | Delete files | Snapshots |")
    print("|---|---|---|---|---|---|")
    for table, t in result["layout"].items():
        print(
            f"| {table} | {t['data_files']} | {t['data_mb']} | {t['avg_file_mb']} "
            f"| {t['delete_files']} | {t['snapshots']} |"
        )


if __name__ == "__main__":
    main()
