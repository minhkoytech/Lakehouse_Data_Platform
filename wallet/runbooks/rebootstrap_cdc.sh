#!/usr/bin/env bash
# Runbook: rebuild the e-wallet CDC streams from a fresh snapshot.
#
# Use it when the topics hold events consumers cannot process, e.g. updates captured before
# REPLICA IDENTITY FULL was set (no "before" image). Steps:
#   1. stop the generator and cancel the Flink job;
#   2. stop the connector, drop its offsets and replication slot;
#   3. delete the wallet.public.* topics and the Flink consumer group, drop lake.wallet.*;
#   4. make sure every table has REPLICA IDENTITY FULL;
#   5. resume the connector (new slot, consistent snapshot), resubmit the job, restart traffic.
# Run from the repository root with the stream profile up. Synthetic data only.
set -euo pipefail

dc() { docker compose --profile stream "$@"; }
CONNECT=http://localhost:8083
FLINK=http://localhost:8082
TABLES="users wallets merchants transactions ledger_entries"

echo "1. stop traffic and the Flink job"
dc stop wallet-generator
for jid in $(curl -fs "$FLINK/jobs/overview" | grep -o '"jid":"[^"]*","name":"wallet-cdc-to-iceberg"' | cut -d'"' -f4); do
    curl -fs -X PATCH "$FLINK/jobs/$jid?mode=cancel" > /dev/null && echo "   cancelled $jid"
done

echo "2. stop the connector, drop its offsets and the replication slot"
curl -fs -X PUT "$CONNECT/connectors/wallet-cdc/stop" > /dev/null
sleep 10
curl -fs -X DELETE "$CONNECT/connectors/wallet-cdc/offsets"
echo
dc exec -T wallet-db psql -U wallet -d wallet -c \
    "SELECT pg_drop_replication_slot('wallet_cdc') FROM pg_replication_slots WHERE slot_name = 'wallet_cdc'"

echo "3. delete topics, the consumer group and the Iceberg tables"
for t in $TABLES; do dc exec -T redpanda rpk topic delete "wallet.public.$t" || true; done
dc exec -T redpanda rpk group delete flink-wallet-iceberg || true
for t in $TABLES; do dc exec -T trino trino --execute "DROP TABLE IF EXISTS lake.wallet.$t"; done

echo "4. full before-images on every captured table"
for t in $TABLES; do
    dc exec -T wallet-db psql -U wallet -d wallet -q -c "ALTER TABLE $t REPLICA IDENTITY FULL"
done

echo "5. resume: snapshot, job, traffic"
curl -fs -X PUT "$CONNECT/connectors/wallet-cdc/resume" > /dev/null
for t in $TABLES; do
    until dc exec -T redpanda rpk topic list | grep -q "wallet.public.$t "; do
        echo "   waiting for the snapshot to create wallet.public.$t..."
        sleep 5
    done
done
dc up -d --force-recreate flink-sql-submit
dc start wallet-generator
echo "done: watch http://localhost:8082 for the job and http://localhost:8085 for the topics"
