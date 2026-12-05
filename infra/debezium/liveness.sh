#!/bin/bash
# Healthcheck of the Kafka Connect worker that doubles as its liveness probe.
#
# Healthy means the REST API answers. On top of that it repairs two states in which Connect
# reports nothing wrong yet moves no data:
#
# - a FAILED task: Connect never restarts one by itself, so this restarts it over REST;
# - a silent stall: the connector and its task say RUNNING but Debezium has written no
#   heartbeat (one every heartbeat.interval.ms, even without changes in Postgres) for
#   LIVENESS_STALL_SECONDS. Then the worker itself is restarted, by stopping the JVM (PID 1)
#   and letting the restart policy start it again; Docker Compose has no liveness restarts
#   of its own (on Kubernetes this would be a livenessProbe).
#
# The source-db-down drill found such a stall: after a Redpanda restart, the worker's reader
# of the _connect_offsets topic stopped receiving new records, so the task's next offset
# read, when it retried after Postgres came back, waited forever with the task RUNNING.
# A task restart would not help there; the reader belongs to the worker.
#
# The stall clock only runs while the heartbeat topic can be read and the connector is
# RUNNING, so a broker outage, a paused connector or one not registered yet never trips it.
# It does run during a snapshot, which writes no heartbeats: for large tables, raise
# LIVENESS_STALL_SECONDS above the snapshot time.
set -u

REST="http://localhost:8083"
CONNECTOR="${LIVENESS_CONNECTOR:-wallet-cdc}"
TOPIC="${LIVENESS_HEARTBEAT_TOPIC:-__debezium-heartbeat.wallet}"
STALL_SECONDS="${LIVENESS_STALL_SECONDS:-120}"
STATE="${LIVENESS_STATE_FILE:-/tmp/liveness.state}"
now=$(date +%s)

log() {
    # PID 1's stdout, so the message shows in `docker compose logs debezium`.
    echo "$(date -u +%Y-%m-%dT%H:%M:%S) liveness: $*" > /proc/1/fd/1
}

{ read -r last_end last_change < "${STATE}"; } 2>/dev/null || { last_end=-1; last_change=${now}; }

restart_clock() {
    echo "${last_end} ${now}" > "${STATE}"
}

if ! status=$(curl -fsS -m 10 "${REST}/connectors/${CONNECTOR}/status" 2>/dev/null); then
    restart_clock
    # Not registered yet (404) is fine as long as the REST API answers.
    curl -fsS -m 10 "${REST}/" > /dev/null
    exit $?
fi

if echo "${status}" | grep -q '"state":"FAILED"'; then
    log "${CONNECTOR} has a FAILED connector or task; restarting it"
    curl -fsS -m 30 -X POST \
        "${REST}/connectors/${CONNECTOR}/restart?includeTasks=true&onlyFailed=true" > /dev/null
    restart_clock
    exit 0
fi

states=$(echo "${status}" | grep -o '"state":"[A-Z]*"' | sort -u)
if [ "${states}" != '"state":"RUNNING"' ]; then
    restart_clock
    exit 0
fi

# Sum of the end offsets of the heartbeat topic's partitions; empty if it cannot be read.
# KAFKA_OPTS is emptied: the worker's carries the JMX exporter agent, which would try to bind
# its port again in this JVM, fail, and exit it, so the probe would never see an offset.
end=$(KAFKA_OPTS="" KAFKA_HEAP_OPTS="-Xms16m -Xmx64m" timeout 20 /kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "${BOOTSTRAP_SERVERS}" --topic "${TOPIC}" --time -1 2>/dev/null \
    | awk -F: '{ sum += $NF; n++ } END { if (n) print sum }')
if [ -z "${end}" ]; then
    restart_clock
    exit 0
fi

if [ "${end}" != "${last_end}" ]; then
    echo "${end} ${now}" > "${STATE}"
    exit 0
fi

stalled=$((now - last_change))
if [ "${stalled}" -ge "${STALL_SECONDS}" ]; then
    log "${CONNECTOR} is RUNNING but wrote no heartbeat for ${stalled} s; restarting the worker"
    rm -f "${STATE}"
    kill -TERM 1
    exit 1
fi
exit 0
