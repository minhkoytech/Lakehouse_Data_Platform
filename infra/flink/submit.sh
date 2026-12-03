#!/bin/bash
# Submits the e-wallet CDC job to the Flink session cluster, unless it is already running.
# Safe to run again: a second copy of the job would write every change twice.
set -euo pipefail

JOBMANAGER="${JOBMANAGER_HOST:-flink-jobmanager}"
REST="http://${JOBMANAGER}:8081"
JOB_NAME="wallet-cdc-to-iceberg"

until curl -fs "${REST}/overview" > /dev/null; do
    echo "waiting for the Flink JobManager..."
    sleep 5
done

if curl -fs "${REST}/jobs/overview" | grep -q "\"name\":\"${JOB_NAME}\",[^}]*\"state\":\"RUNNING\""; then
    echo "job ${JOB_NAME} is already running; nothing to do"
    exit 0
fi

# Client-only configuration: talk to the session cluster over REST.
conf_dir=$(mktemp -d)
cp /opt/flink/conf/log4j* "${conf_dir}/"
cat > "${conf_dir}/config.yaml" <<EOF
rest:
  address: ${JOBMANAGER}
  port: 8081
jobmanager:
  rpc:
    address: ${JOBMANAGER}
execution:
  target: remote
EOF

# The salt for phone-number hashes comes from the environment, never from the repository.
job_sql=$(mktemp --suffix=.sql)
sed "s/__PII_SALT__/${PII_SALT:?set PII_SALT}/g" /opt/flink/sql/wallet_to_iceberg.sql > "${job_sql}"

FLINK_CONF_DIR="${conf_dir}" /opt/flink/bin/sql-client.sh -f "${job_sql}"
rm -f "${job_sql}"
echo "submitted ${JOB_NAME}"
