#!/bin/sh
# Least-privilege role for Debezium: log in, stream the replication slot, read the tables.
# The password comes from the environment, so it never sits in a file in the repository.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v pw="$DEBEZIUM_PASSWORD" <<'EOSQL'
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD :'pw';
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
EOSQL
