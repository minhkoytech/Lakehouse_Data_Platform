#!/usr/bin/env bash
# Creates the kind cluster (if missing) and deploys the batch lakehouse to it:
# storage, catalog, Spark Connect, Trino and Airflow. Safe to run again after a change.
#
#   k8s/up.sh            from the repository root, with .env filled in (see .env.example)
#
# Needs docker, kind, kubectl and helm. Stop the Compose stack first (same host ports).
set -euo pipefail

cd "$(dirname "$0")/.."
CLUSTER=lakehouse
NS=lakehouse
AIRFLOW_CHART_VERSION=1.22.0
TRINO_CHART_VERSION=1.45.0
SPARK_IMAGE=lakehouse-platform/spark:4.0.1
AIRFLOW_BASE_IMAGE=lakehouse-platform/airflow:3.3.2
# Images the cluster pulls itself if they are not in the local Docker cache.
PUBLIC_IMAGES=(rustfs/rustfs:1.0.6 amazon/aws-cli:2.42.1 apache/iceberg-rest-fixture:1.10.1
  postgres:16.16-alpine trinodb/trino:484)

log() { printf '\n==> %s\n' "$*"; }

# Charts are downloaded once and kept, so later runs need no network for them. Each source
# is tried in turn: the Airflow chart index points at archive.apache.org, which is often slow
# or unreachable, and the Apache CDN serves the same file.
CHART_CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/lakehouse-platform/charts"
chart() { # chart NAME VERSION SOURCE... -> prints the path of the chart archive
  local name=$1 version=$2 file="$CHART_CACHE/$1-$2.tgz" source
  shift 2
  [ -f "$file" ] && { echo "$file"; return; }
  mkdir -p "$CHART_CACHE"
  for source in "$@"; do
    case "$source" in
      *.tgz) helm pull "$source" -d "$CHART_CACHE" > /dev/null ;;
      *) helm pull "$name" --repo "$source" --version "$version" -d "$CHART_CACHE" > /dev/null ;;
    esac && [ -f "$file" ] && { echo "$file"; return; }
    echo "could not download $name $version from $source" >&2
  done
  return 1
}

for tool in docker kind kubectl helm; do
  command -v "$tool" > /dev/null || { echo "$tool not found on PATH" >&2; exit 1; }
done
[ -f .env ] || { echo ".env not found: copy .env.example to .env and set the secrets" >&2; exit 1; }
set -a
# shellcheck disable=SC1091
. ./.env
set +a

log "Cluster"
if grep -qx "$CLUSTER" <<< "$(kind get clusters 2> /dev/null)"; then
  echo "kind cluster $CLUSTER already exists"
else
  kind create cluster --config k8s/kind-cluster.yaml --wait 2m
fi
kubectl config use-context "kind-$CLUSTER" > /dev/null

log "Images"
# No provenance attestation: it carries a timestamp, so every build, even one served from
# cache, would get a new ID and be loaded into the cluster again.
build() { docker build -q --provenance=false "$@"; }
build -t "$SPARK_IMAGE" infra/spark
build -t "$AIRFLOW_BASE_IMAGE" infra/airflow
# Tag = hash of the base image and of the code baked in, so a code change gives a new tag and
# the chart rolls every Airflow pod onto it; an unchanged tree reuses the image.
code_hash=$(
  {
    docker image inspect --format '{{.Id}}' "$AIRFLOW_BASE_IMAGE"
    git ls-files -co --exclude-standard -- airflow/dags jobs dbt contracts k8s/images |
      grep -v '__pycache__' | sort | xargs sha256sum
  } | sha256sum | cut -c1-12
)
AIRFLOW_IMAGE="lakehouse-platform/airflow-k8s:$code_hash"
build -t "$AIRFLOW_IMAGE" -f k8s/images/airflow.Dockerfile \
  --build-arg BASE_IMAGE="$AIRFLOW_BASE_IMAGE" .
# kind nodes cannot see the host's images: copy them in, unless the node already has this
# exact build. kind's own check compares IDs that never match with Docker's containerd image
# store (manifest digest against config digest) and would copy gigabytes on every run.
on_node() {
  grep -q "$(docker image inspect --format '{{.Id}}' "$1")" <<< \
    "$(docker exec "$CLUSTER-control-plane" ctr -n k8s.io images ls "name==docker.io/$1" 2> /dev/null)"
}
for image in "$SPARK_IMAGE" "$AIRFLOW_IMAGE"; do
  on_node "$image" || kind load docker-image --name "$CLUSTER" "$image"
done
# Public images too when Docker has them, so the cluster does not download them again.
# Docker Desktop's containerd image store keeps the index of every platform, which
# `kind load docker-image` cannot import; an archive of one platform imports fine.
arch=$(docker version --format '{{.Server.Arch}}')
for image in "${PUBLIC_IMAGES[@]}"; do
  docker image inspect "$image" > /dev/null 2>&1 || continue
  docker exec "$CLUSTER-control-plane" crictl inspecti "$image" > /dev/null 2>&1 && continue
  archive=$(mktemp)
  docker save --platform "linux/$arch" -o "$archive" "$image"
  kind load image-archive --name "$CLUSTER" "$archive"
  rm -f "$archive"
done

log "Namespace and secrets (from .env)"
# k8s/base owns the namespace (and its labels); this only makes sure it exists for the secrets.
kubectl get namespace "$NS" > /dev/null 2>&1 || kubectl create namespace "$NS"
apply_secret() { kubectl -n "$NS" create secret generic "$@" --dry-run=client -o yaml | kubectl apply -f -; }
existing_secret() {
  kubectl -n "$NS" get secret "$1" -o "jsonpath={.data.$2}" 2> /dev/null | base64 -d 2> /dev/null || true
}
random_key() { head -c 32 /dev/urandom | base64 | tr '+/' '-_'; }

apply_secret lakehouse-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="${S3_ACCESS_KEY:?set S3_ACCESS_KEY in .env}" \
  --from-literal=AWS_SECRET_ACCESS_KEY="${S3_SECRET_KEY:?set S3_SECRET_KEY in .env}"
: "${AIRFLOW_DB_PASSWORD:?set AIRFLOW_DB_PASSWORD in .env}"
apply_secret airflow-db --from-literal=password="$AIRFLOW_DB_PASSWORD"
apply_secret airflow-metadata \
  --from-literal=connection="postgresql://airflow:${AIRFLOW_DB_PASSWORD}@airflow-db:5432/airflow"
apply_secret airflow-jwt --from-literal=jwt-secret="${AIRFLOW_JWT_SECRET:?set AIRFLOW_JWT_SECRET in .env}"
# An empty AIRFLOW_FERNET_KEY gets a generated key, kept across runs: a new key would make
# the connections and variables already stored in the database unreadable.
fernet_key="${AIRFLOW_FERNET_KEY:-$(existing_secret airflow-fernet-key fernet-key)}"
apply_secret airflow-fernet-key --from-literal=fernet-key="${fernet_key:-$(random_key)}"
api_key="$(existing_secret airflow-api-secret-key api-secret-key)"
apply_secret airflow-api-secret-key --from-literal=api-secret-key="${api_key:-$(random_key)}"

log "Storage, catalog, Spark Connect and Airflow's database"
kubectl -n "$NS" delete job storage-init --ignore-not-found
kubectl apply -k k8s/base
kubectl -n "$NS" rollout status statefulset/object-store --timeout=5m
kubectl -n "$NS" wait --for=condition=complete job/storage-init --timeout=5m
kubectl -n "$NS" rollout status deployment/iceberg-rest --timeout=5m
kubectl -n "$NS" rollout status statefulset/airflow-db --timeout=5m
kubectl -n "$NS" rollout status deployment/spark --timeout=10m

log "Trino (chart trino/trino $TRINO_CHART_VERSION)"
trino_chart=$(chart trino "$TRINO_CHART_VERSION" https://trinodb.github.io/charts)
helm upgrade --install trino "$trino_chart" -n "$NS" -f k8s/helm/trino-values.yaml \
  --wait --timeout 10m

log "Airflow (chart apache-airflow/airflow $AIRFLOW_CHART_VERSION, image $AIRFLOW_IMAGE)"
# The password goes in through a file, so no character in it needs escaping for --set.
password_file=$(mktemp)
trap 'rm -f "$password_file"' EXIT
printf '%s' "${AIRFLOW_ADMIN_PASSWORD:?set AIRFLOW_ADMIN_PASSWORD in .env}" > "$password_file"
# No --wait: the chart's migration job is a post-install hook, and the Airflow pods wait for
# it, so --wait would deadlock. The rollouts below wait instead.
airflow_chart=$(chart airflow "$AIRFLOW_CHART_VERSION" https://airflow.apache.org \
  "https://dlcdn.apache.org/airflow/helm-chart/$AIRFLOW_CHART_VERSION/airflow-$AIRFLOW_CHART_VERSION.tgz")
helm upgrade --install airflow "$airflow_chart" -n "$NS" -f k8s/helm/airflow-values.yaml \
  --set-string images.airflow.tag="$code_hash" \
  --set-string createUserJob.defaultUser.username="${AIRFLOW_ADMIN_USER:-airflow}" \
  --set-file createUserJob.defaultUser.password="$password_file" \
  --timeout 15m
for component in api-server scheduler dag-processor; do
  kubectl -n "$NS" rollout status "deployment/airflow-$component" --timeout=10m
done

log "Ready"
kubectl -n "$NS" get pods
cat << INFO

  Airflow     http://localhost:8080   (${AIRFLOW_ADMIN_USER:-airflow} / AIRFLOW_ADMIN_PASSWORD)
  Trino       http://localhost:8090
  RustFS      http://localhost:9001   (S3 API on :9000)
  Spark UI    http://localhost:4040   (Spark Connect on sc://localhost:15002)

  Smoke test: k8s/smoke.sh     Remove everything: k8s/down.sh
INFO
