#!/usr/bin/env bash
# Runs the platform_smoke_test DAG on the cluster and checks how it ran:
#   - the DAG run succeeds: storage -> Spark writes an Iceberg table -> Trino reads it back;
#   - each task ran in a pod of its own (KubernetesExecutor);
#   - Spark ran the write on executor pods (spark.master is k8s://, so there is no other way).
set -euo pipefail

NS=lakehouse
DAG=platform_smoke_test
TIMEOUT_S=${SMOKE_TIMEOUT_S:-900}
airflow() { kubectl -n "$NS" exec deploy/airflow-scheduler -c scheduler -- airflow "$@"; }
# Pods scheduled in the namespace since $1 (Kubernetes keeps these events for an hour).
# creationTimestamp is always set; eventTime is empty on some events and prints as "null".
scheduled_pods() {
  kubectl -n "$NS" get events --field-selector reason=Scheduled \
    -o jsonpath='{range .items[*]}{.metadata.creationTimestamp} {.involvedObject.name}{"\n"}{end}' |
    awk -v since="$1" '$1 >= since { print $2 }' | sort -u
}

started=$(date -u +%Y-%m-%dT%H:%M:%SZ)
echo "Waiting for the DAG processor to parse $DAG..."
for _ in $(seq 60); do
  airflow dags details "$DAG" > /dev/null 2>&1 && break
  sleep 5
done
airflow dags unpause "$DAG" > /dev/null
run_id="k8s-smoke-$(date -u +%Y%m%dT%H%M%S)"
airflow dags trigger "$DAG" --run-id "$run_id" > /dev/null
echo "Triggered $DAG run $run_id"

state=""
deadline=$((SECONDS + TIMEOUT_S))
while [ $SECONDS -lt $deadline ]; do
  state=$(kubectl -n "$NS" exec deploy/airflow-scheduler -c scheduler -- bash -c \
    "airflow dags list-runs $DAG -o json 2>/dev/null | python -c \"import json, sys; print(next((r['state'] for r in json.load(sys.stdin) if r['run_id'] == '$run_id'), 'missing'))\"")
  case "$state" in
    success | failed) break ;;
  esac
  sleep 10
done
echo "DAG run state: ${state:-unknown}"
airflow tasks states-for-dag-run "$DAG" "$run_id" || true

pods=$(scheduled_pods "$started")
task_pods=$(grep -c '^platform-smoke-test-' <<< "$pods" || true)
executor_pods=$(grep -c '^spark-exec-' <<< "$pods" || true)
echo "Pods scheduled since $started: $task_pods Airflow task pod(s), $executor_pods Spark executor pod(s)"

if [ "$state" != success ]; then
  echo "Smoke test FAILED: DAG run is ${state:-unknown}" >&2
  exit 1
fi
if [ "$task_pods" -lt 3 ] || [ "$executor_pods" -lt 1 ]; then
  echo "Smoke test FAILED: expected 3 task pods and at least 1 executor pod" >&2
  exit 1
fi
echo "Smoke test passed"
