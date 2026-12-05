"""The static lineage of the streaming path (lineage/streaming.yml) against the code it describes.

Every job's inputs and outputs are read again from its definition: the Debezium connector
configs, the Flink SQL and the ClickHouse DDL. A topic or table added there without a change
to streaming.yml fails here, so the lineage in Marquez cannot drift from the code silently.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from pathlib import Path

import pytest
import yaml

from jobs import lineage as names
from lineage.emit_static import build_events, load, run_id

ROOT = Path(__file__).resolve().parents[1]
GRAPH = load(ROOT / "lineage" / "streaming.yml")
JOBS = {job["name"]: job for job in GRAPH["jobs"]}


def statements(path: Path) -> list[str]:
    sql = re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
    return [s.strip() for s in sql.split(";") if s.strip()]


def debezium_lineage() -> dict:
    jobs = {}
    for path in sorted((ROOT / "wallet" / "connectors").glob("*.json")):
        config = json.loads(path.read_text(encoding="utf-8"))
        assert names.WALLET_DB == (
            f"postgres://{config['database.hostname']}:{config['database.port']}"
        )
        tables = config["table.include.list"].split(",")
        jobs[path.stem] = (
            path,
            {(names.WALLET_DB, f"{config['database.dbname']}.{t}") for t in tables},
            {(names.KAFKA, f"{config['topic.prefix']}.{t}") for t in tables},
        )
    return jobs


CREATE_TABLE = re.compile(
    r"CREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.]+)", re.I
)
INSERT_INTO = re.compile(r"INSERT\s+INTO\s+([\w.]+)", re.I)
PIPELINE_NAME = re.compile(r"SET\s+'pipeline\.name'\s*=\s*'([^']+)'", re.I)


def flink_lineage() -> dict:
    jobs = {}
    for path in sorted((ROOT / "infra" / "flink" / "sql").glob("*.sql")):
        topics, sinks, job_name = {}, set(), None
        for stmt in statements(path):
            if m := PIPELINE_NAME.search(stmt):
                job_name = m[1]
            if (table := CREATE_TABLE.search(stmt)) and (
                topic := re.search(r"'topic'\s*=\s*'([^']+)'", stmt)
            ):
                servers = re.search(r"'properties\.bootstrap\.servers'\s*=\s*'([^']+)'", stmt)
                assert names.KAFKA == f"kafka://{servers[1]}", path
                topics[table[1]] = topic[1]
            sinks.update(INSERT_INTO.findall(stmt))

        assert job_name, f"{path} sets no pipeline.name"
        inputs = {flink_dataset(t, topics) for t in topics if t not in sinks}
        jobs[job_name] = (path, inputs, {flink_dataset(t, topics) for t in sinks})
    return jobs


def flink_dataset(table: str, topics: dict[str, str]) -> tuple[str, str]:
    if table in topics:
        return (names.KAFKA, topics[table])
    # Otherwise an Iceberg table of Flink's catalog `lake`, the same as Trino's.
    assert table.startswith("lake."), table
    return (names.TRINO, table)


MATERIALIZED_VIEW = re.compile(
    r"CREATE\s+MATERIALIZED\s+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?[\w.]+\s+TO\s+([\w.]+)\s+AS.*?\bFROM\s+([\w.]+)",
    re.I | re.S,
)


def clickhouse_lineage() -> dict:
    """One job per Kafka engine table: the topics it consumes, the tables its views fill."""
    queues, targets = {}, defaultdict(set)
    for path in sorted((ROOT / "infra" / "clickhouse" / "initdb").glob("*.sql")):
        for stmt in statements(path):
            topics = re.search(r"kafka_topic_list\s*=\s*'([^']+)'", stmt)
            if (table := CREATE_TABLE.search(stmt)) and topics:
                brokers = re.search(r"kafka_broker_list\s*=\s*'([^']+)'", stmt)
                assert names.KAFKA == f"kafka://{brokers[1]}", path
                queues[table[1]] = (path, {(names.KAFKA, t.strip()) for t in topics[1].split(",")})
            elif view := MATERIALIZED_VIEW.search(stmt):
                targets[view[2]].add((names.CLICKHOUSE, view[1]))
    return {
        f"clickhouse.{queue}": (path, inputs, targets[queue])
        for queue, (path, inputs) in queues.items()
    }


FROM_CODE = {**debezium_lineage(), **flink_lineage(), **clickhouse_lineage()}


def declared(job: dict, direction: str) -> set[tuple[str, str]]:
    sources = GRAPH["sources"]
    return {(sources[s], n) for s, ns in job.get(direction, {}).items() for n in ns}


def test_namespaces_are_the_ones_the_dags_use() -> None:
    assert GRAPH["sources"] == {
        "wallet-db": names.WALLET_DB,
        "kafka": names.KAFKA,
        "lake": names.TRINO,
        "clickhouse": names.CLICKHOUSE,
    }
    env = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))[
        "x-airflow-common"
    ]["environment"]
    # Airflow tasks, dbt-ol and the streaming jobs share one job namespace.
    assert (
        env["AIRFLOW__OPENLINEAGE__NAMESPACE"] == env["OPENLINEAGE_NAMESPACE"] == GRAPH["namespace"]
    )


def test_every_streaming_job_is_declared() -> None:
    assert set(JOBS) == set(FROM_CODE)


@pytest.mark.parametrize("name", sorted(FROM_CODE))
def test_declared_lineage_matches_the_code(name: str) -> None:
    path, inputs, outputs = FROM_CODE[name]
    job = JOBS[name]
    assert ROOT / job["code"] == path
    assert declared(job, "inputs") == inputs
    assert declared(job, "outputs") == outputs


def test_events() -> None:
    events = build_events(GRAPH)
    assert [e.job.name for e in events] == list(JOBS)
    for event in events:
        assert event.job.namespace == "lakehouse"
        assert event.job.facets["jobType"].processingType == "STREAMING"
        assert event.job.facets["sourceCodeLocation"].url.endswith(JOBS[event.job.name]["code"])
    wallet_cdc = events[0]
    assert {(d.namespace, d.name) for d in wallet_cdc.inputs} == declared(
        JOBS["wallet-cdc"], "inputs"
    )


def test_run_id_changes_only_with_the_definition() -> None:
    job = JOBS["wallet-analytics-feed"]
    assert run_id("lakehouse", job) == run_id("lakehouse", dict(job))
    changed = {**job, "outputs": {"kafka": ["wallet.analytics.transactions.v2"]}}
    assert run_id("lakehouse", job) != run_id("lakehouse", changed)
