#!/bin/bash
# Submits every job in /opt/flink/sql/*.sql to the Flink session cluster, skipping jobs that
# are already there. Each file names its job with SET 'pipeline.name' = '...'.
# A second copy of a job would write every change twice, so a job counts as there in any
# state but finished, cancelled or failed.
#
# Each job checkpoints under ${CHECKPOINTS}/<job name>/<job id>/ and is resumed from its
# newest retained checkpoint, also after a cancel. The session cluster has no high
# availability, so a JobManager restart loses its jobs; resuming from the checkpoint brings
# back the Kafka offsets, the Iceberg files not committed yet and the fraud rules' pattern
# state. Starting from the committed Kafka offsets alone could skip data whose Iceberg commit
# had not happened. Checkpoints of earlier runs are deleted once the new run has its own, and
# a resume that only crash-loops sets its checkpoint aside (see check_crash_loop).
# After an incompatible change to a job's SQL, delete its checkpoint directory to start it
# fresh from the committed Kafka offsets.
#
# With WATCH_INTERVAL set (seconds), it keeps checking and resubmits a job that has gone, for
# example after a JobManager restart. Stop this service before cancelling a job on purpose.
set -euo pipefail

JOBMANAGER="${JOBMANAGER_HOST:-flink-jobmanager}"
REST="http://${JOBMANAGER}:8081"
SQL_DIR="${SQL_DIR:-/opt/flink/sql}"
CHECKPOINTS="${CHECKPOINTS:-/opt/flink/checkpoints}"
WATCH_INTERVAL="${WATCH_INTERVAL:-}"
ALIVE="CREATED|INITIALIZING|RUNNING|RESTARTING|FAILING|CANCELLING|RECONCILING|SUSPENDED"
# Restarts after which a job resumed from a checkpoint, with no checkpoint of its own since,
# counts as stuck in a crash loop (about 3 minutes with the exponential-delay strategy).
MAX_RESTARTS_AFTER_RESUME="${MAX_RESTARTS_AFTER_RESUME:-10}"
QUARANTINE="${CHECKPOINTS}/_quarantine"
RESUMED=$(mktemp -d) # per job name: "<job id> <checkpoint>" of the jobs resumed here

# Client configuration: talk to the session cluster over REST. The SQL client builds each
# job's configuration from this file, not from the cluster's, so job settings go here too:
# keep the last checkpoint when a job is cancelled, so it can be resumed from it.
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
  checkpointing:
    externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
EOF

# Once a running job has a checkpoint of its own, the checkpoints of its earlier runs are
# stale: resuming from one would rewind the job. Delete them, so the newest-checkpoint rule
# below can never fall back to one.
prune_earlier_runs() {
    local job_name=$1 jid=$2 dir
    [ -n "${job_name}" ] && [ -n "${jid}" ] || return 0
    compgen -G "${CHECKPOINTS}/${job_name}/${jid}/chk-*/_metadata" > /dev/null || return 0
    for dir in "${CHECKPOINTS}/${job_name}"/*/; do
        if [ "$(basename "${dir}")" != "${jid}" ]; then
            echo "deleting checkpoints of an earlier run of ${job_name}: ${dir}"
            rm -rf "${dir}"
        fi
    done
}

# A job resumed from a checkpoint that keeps failing before it completes one of its own may be
# failing because of that checkpoint: the fraud job once restored pattern state referring to
# an event the state no longer held, and threw a NullPointerException on every restart.
# Cancel it and move that checkpoint's run to ${QUARANTINE} (kept for analysis, not used
# again); the next round starts the job from its committed Kafka offsets.
check_crash_loop() {
    local job_name=$1 jid=$2 resumed_jid checkpoint completed restarts
    [ -f "${RESUMED}/${job_name}" ] || return 0
    read -r resumed_jid checkpoint < "${RESUMED}/${job_name}"
    [ "${resumed_jid}" = "${jid}" ] || return 0
    completed=$(curl -fs "${REST}/jobs/${jid}/checkpoints" \
        | grep -Eo '"completed":[0-9]+' | head -n 1 | cut -d: -f2 || true)
    if [ "${completed:-0}" -gt 0 ]; then
        rm -f "${RESUMED}/${job_name}" # the resume worked
        return 0
    fi
    restarts=$(curl -fs "${REST}/jobs/${jid}/metrics?get=numRestarts" \
        | grep -Eo '"value":"[0-9]+' | grep -Eo '[0-9]+$' || true)
    [ "${restarts:-0}" -ge "${MAX_RESTARTS_AFTER_RESUME}" ] || return 0
    echo "${job_name} restarted ${restarts} times since resuming from ${checkpoint} and" \
        "completed no checkpoint; cancelling it and quarantining that checkpoint" >&2
    curl -fs -X PATCH "${REST}/jobs/${jid}?mode=cancel" > /dev/null || true
    mkdir -p "${QUARANTINE}/${job_name}"
    mv "$(dirname "${checkpoint}")" "${QUARANTINE}/${job_name}/" || true
    rm -f "${RESUMED}/${job_name}"
}

submit_missing() {
    local failed=0 overview job_name jid job_sql latest output
    until overview=$(curl -fs "${REST}/jobs/overview"); do
        echo "waiting for the Flink JobManager..."
        sleep 5
    done
    for sql_file in "${SQL_DIR}"/*.sql; do
        job_name=$(sed -n "s/^SET 'pipeline.name' = '\(.*\)';/\1/p" "${sql_file}")
        if [ -z "${job_name}" ]; then
            echo "skipping ${sql_file}: no SET 'pipeline.name'"
            continue
        fi
        jid=$(echo "${overview}" \
            | grep -Eo "\"jid\":\"[0-9a-f]+\",\"name\":\"${job_name}\",[^}]*\"state\":\"(${ALIVE})\"" \
            | head -n 1 | sed 's/^"jid":"\([0-9a-f]*\)".*/\1/' || true)
        if [ -n "${jid}" ]; then
            [ -n "${WATCH_INTERVAL}" ] || echo "job ${job_name} is already there; nothing to do"
            check_crash_loop "${job_name}" "${jid}"
            prune_earlier_runs "${job_name}" "${jid}"
            continue
        fi
        job_sql=$(mktemp --suffix=.sql)
        echo "SET 'state.checkpoints.dir' = 'file://${CHECKPOINTS}/${job_name}';" > "${job_sql}"
        # Newest retained checkpoint of any earlier run of this job.
        latest=$(ls -t "${CHECKPOINTS}/${job_name}"/*/chk-*/_metadata 2>/dev/null | head -n 1 || true)
        if [ -n "${latest}" ]; then
            echo "resuming ${job_name} from $(dirname "${latest}")"
            echo "SET 'execution.savepoint.path' = 'file://$(dirname "${latest}")';" >> "${job_sql}"
        else
            echo "no checkpoint for ${job_name}; starting from the committed Kafka offsets"
        fi
        # The salt for phone-number hashes comes from the environment, never from the repository.
        sed "s/__PII_SALT__/${PII_SALT:?set PII_SALT}/g" "${sql_file}" >> "${job_sql}"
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
        if [ -n "${latest}" ]; then
            jid=$(echo "${output}" | sed -n 's/.*Job ID: \([0-9a-f]*\).*/\1/p' | tail -n 1)
            echo "${jid} $(dirname "${latest}")" > "${RESUMED}/${job_name}"
        fi
    done
    return "${failed}"
}

if [ -z "${WATCH_INTERVAL}" ]; then
    submit_missing
    exit $?
fi
echo "watching the Flink jobs every ${WATCH_INTERVAL} s"
# As PID 1, bash ignores SIGTERM unless it traps it, and Docker then kills it after 10 s.
# Sleeping in the background lets the trap run at once.
trap 'echo "stopped watching"; exit 0' TERM INT
while true; do
    submit_missing || echo "will retry in ${WATCH_INTERVAL} s" >&2
    sleep "${WATCH_INTERVAL}" &
    wait $!
done
