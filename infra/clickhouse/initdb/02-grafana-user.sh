#!/bin/sh
# Read-only ClickHouse user for Grafana. readonly = 2 forbids writes and DDL but lets the
# client set query settings, which the Grafana plugin does. The password comes from the
# environment, never from the repository.
set -e
clickhouse client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery <<EOSQL
CREATE USER IF NOT EXISTS grafana IDENTIFIED WITH sha256_password BY '${GRAFANA_CH_PASSWORD}'
    SETTINGS readonly = 2;
GRANT SELECT ON wallet.* TO grafana;
EOSQL
