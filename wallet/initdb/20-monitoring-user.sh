#!/bin/sh
# Read-only role for monitoring: pg_monitor reads the statistics views (replication slots
# included) for the Prometheus exporter, and one function tells the data exporter how fresh
# the transactions are. The role cannot read a single row of wallet data.
#
# Runs on first start only. For an existing database, run it once by hand (it is idempotent):
#   docker compose exec -T wallet-db sh < wallet/initdb/20-monitoring-user.sh
set -e
psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER:-wallet}" --dbname "${POSTGRES_DB:-wallet}" \
    -v pw="$MONITORING_PASSWORD" <<'EOSQL'
SELECT 'CREATE ROLE monitoring LOGIN' WHERE NOT EXISTS (
    SELECT FROM pg_roles WHERE rolname = 'monitoring') \gexec
ALTER ROLE monitoring WITH LOGIN PASSWORD :'pw';
GRANT pg_monitor TO monitoring;

-- SECURITY DEFINER: runs with its owner's rights, so the newest commit time is all the
-- monitoring role learns. Uses the index on created_at.
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE OR REPLACE FUNCTION monitoring.latest_transaction_at() RETURNS timestamptz
    LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
    AS 'SELECT max(created_at) FROM public.transactions';
REVOKE ALL ON FUNCTION monitoring.latest_transaction_at() FROM PUBLIC;
GRANT USAGE ON SCHEMA monitoring TO monitoring;
GRANT EXECUTE ON FUNCTION monitoring.latest_transaction_at() TO monitoring;
EOSQL
