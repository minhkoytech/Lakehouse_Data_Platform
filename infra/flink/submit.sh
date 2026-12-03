#!/bin/bash
# Submits every job in /opt/flink/sql/*.sql to the Flink session cluster, skipping jobs that
# already run. Each file names its job with SET 'pipeline.name' = '...'.
# Safe to run again: a second copy of a job would write every change twice.
set -euo pipefail

JOBMANAGER="${JOBMANAGER_HOST:-flink-jobmanager}"
REST="http://${JOBMANAGER}:8081"
SQL_DIR="${SQL_DIR:-/opt/flink/sql}"

until curl -fs "${REST}/overview" > /dev/null; do
    echo "waiting for the Flink JobManager..."
    sleep 5
done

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

failed=0
for sql_file in "${SQL_DIR}"/*.sql; do
    job_name=$(sed -n "s/^SET 'pipeline.name' = '\(.*\)';/\1/p" "${sql_file}")
    if [ -z "${job_name}" ]; then
        echo "skipping ${sql_file}: no SET 'pipeline.name'"
        continue
    fi
    if curl -fs "${REST}/jobs/overview" | grep -q "\"name\":\"${job_name}\",[^}]*\"state\":\"RUNNING\""; then
        echo "job ${job_name} is already running; nothing to do"
        continue
    fi
    # The salt for phone-number hashes comes from the environment, never from the repository.
    job_sql=$(mktemp --suffix=.sql)
    sed "s/__PII_SALT__/${PII_SALT:?set PII_SALT}/g" "${sql_file}" > "${job_sql}"
    # sql-client exits 0 even when a statement fails, so look for its error marker.
    output=$(FLINK_CONF_DIR="${conf_dir}" /opt/flink/bin/sql-client.sh -f "${job_sql}" 2>&1) || true
    rm -f "${job_sql}"
    echo "${output}" | tail -n 20
    if echo "${output}" | grep -q "\[ERROR\]"; then
        echo "FAILED to submit ${job_name}" >&2
        failed=1
        continue
    fi
    echo "submitted ${job_name}"
done
exit "${failed}"
