"""OpenLineage dataset names, shared by the DAGs and the static lineage of the streaming path.

Lineage joins jobs through datasets, so a table must have the same name whoever writes or
reads it. Names follow the OpenLineage naming spec, one namespace per data source:

- lake tables as Trino sees them (trino://trino:8080, catalog.schema.table). dbt-ol names
  the dbt models this way, so the Spark bronze load and the Flink CDC job, which write
  Iceberg directly, use the Trino name too rather than a storage path;
- Postgres as postgres://host:port with database.schema.table;
- Kafka as kafka://bootstrap-server with the topic;
- ClickHouse as clickhouse://host:port with database.table;
- object storage as s3://bucket with the key prefix.

lineage/streaming.yml uses the same namespaces; tests/test_lineage.py checks that.
"""

from __future__ import annotations

from openlineage.client.event_v2 import Dataset

TRINO = "trino://trino:8080"
WALLET_DB = "postgres://wallet-db:5432"
KAFKA = "kafka://redpanda:9092"
CLICKHOUSE = "clickhouse://clickhouse:8123"
RAW_BUCKET = "s3://raw"


def lake(table: str) -> Dataset:
    """An Iceberg table in the `lake` catalog, e.g. lake("bronze.gh_events")."""
    return Dataset(namespace=TRINO, name=f"lake.{table}")


def wallet_db(table: str) -> Dataset:
    """A table of the e-wallet source database (schema public)."""
    return Dataset(namespace=WALLET_DB, name=f"wallet.public.{table}")


def clickhouse(table: str) -> Dataset:
    """A ClickHouse table, e.g. clickhouse("wallet.transactions")."""
    return Dataset(namespace=CLICKHOUSE, name=table)


def raw(prefix: str) -> Dataset:
    """A key prefix of the raw bucket: one dataset for all the files below it."""
    return Dataset(namespace=RAW_BUCKET, name=prefix)
