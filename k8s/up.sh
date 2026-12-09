#!/usr/bin/env bash
# Deploys the batch lakehouse to a local kind cluster with Terraform: first the cluster
# (terraform/cluster), then everything in it (terraform/platform): storage, catalog, Spark
# Connect, Trino and Airflow. Safe to run again: with nothing changed, nothing changes.
#
#   k8s/up.sh            from the repository root, with .env filled in (see .env.example)
#
# Needs docker, kind, kubectl, terraform and curl. Stop the Compose stack first (same host
# ports). Between the two Terraform configurations, this script builds the images and loads
# them into the cluster, and downloads the charts: build artefacts, not infrastructure.
set -euo pipefail

cd "$(dirname "$0")/.."
SPARK_IMAGE=lakehouse-platform/spark:4.0.1
AIRFLOW_BASE_IMAGE=lakehouse-platform/airflow:3.3.2
# Images the cluster pulls itself if they are not in the local Docker cache.
PUBLIC_IMAGES=(rustfs/rustfs:1.0.6 amazon/aws-cli:2.42.1 apache/iceberg-rest-fixture:1.10.1
  postgres:16.16-alpine trinodb/trino:484)
# Charts: name, version, SHA-256 of the archive (the digest in the chart repository's index)
# and the URLs to download it from, tried in turn. The Airflow chart's index points at
# archive.apache.org, which is often slow or unreachable; the Apache CDN serves the same
# file while the version is current.
AIRFLOW_CHART=(airflow 1.22.0 1f7d1dfe3d58e2c54899950aba907a43625a18c8b6fb3c54760c21592129a5b6
  https://dlcdn.apache.org/airflow/helm-chart/1.22.0/airflow-1.22.0.tgz
  https://archive.apache.org/dist/airflow/helm-chart/1.22.0/airflow-1.22.0.tgz)
TRINO_CHART=(trino 1.45.0 44d918d371fd68bded77725cf9bb1f85e6dec595d36ac156a1f42b135641f830
  https://github.com/trinodb/charts/releases/download/trino-1.45.0/trino-1.45.0.tgz)

log() { printf '\n==> %s\n' "$*"; }
tf() { terraform -chdir="terraform/$1" "${@:2}"; }
# Terraform on Windows wants C:/... paths, not Git Bash's /c/...
native_path() { if command -v cygpath > /dev/null; then cygpath -m "$1"; else echo "$1"; fi; }

# Charts are downloaded once and kept, so later runs need no network for them.
CHART_CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/lakehouse-platform/charts"
chart() { # chart NAME VERSION SHA256 URL... -> prints the path of the checked archive
  local file="$CHART_CACHE/$1-$2.tgz" sha=$3 url
  if [ ! -f "$file" ]; then
    mkdir -p "$CHART_CACHE"
    for url in "${@:4}"; do
      curl -fsSL --max-time 120 -o "$file.part" "$url" && mv "$file.part" "$file" && break
      echo "could not download $1 $2 from $url" >&2
    done
  fi
  [ -f "$file" ] || return 1
  if ! echo "$sha  $file" | sha256sum -c --status; then
    echo "$file does not match its pinned checksum; deleted it" >&2
    rm -f "$file"
    return 1
  fi
  native_path "$file"
}

for tool in docker kind kubectl terraform curl; do
  command -v "$tool" > /dev/null || { echo "$tool not found on PATH" >&2; exit 1; }
done
[ -f .env ] || { echo ".env not found: copy .env.example to .env and set the secrets" >&2; exit 1; }
set -a
# shellcheck disable=SC1091
. ./.env
set +a

log "Cluster (terraform/cluster)"
tf cluster init -input=false > /dev/null
tf cluster plan -input=false -no-color -out=tfplan | grep -E '^(Plan:|No changes)'
# kind cannot change a cluster in place, so any change to k8s/kind-cluster.yaml plans a new
# cluster, and the old one goes with its data. Never do that without being asked.
if grep -q '"actions":\[[^]]*"delete"' <<< "$(tf cluster show -json tfplan)"; then
  tf cluster show -no-color tfplan >&2
  echo "This plan replaces the kind cluster, which deletes everything in it." \
    "Run k8s/down.sh first if that is what you want." >&2
  exit 1
fi
tf cluster apply -input=false tfplan
CLUSTER=$(tf cluster output -raw name)
kubectl config use-context "$(tf cluster output -raw context_name)" > /dev/null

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
# store (manifest digest against config digest) and would copy gigabytes on every run. The
# provider's kind_load resource has the same problem, and cannot tell a rebuilt image apart.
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

log "Charts"
trino_chart=$(chart "${TRINO_CHART[@]}")
airflow_chart=$(chart "${AIRFLOW_CHART[@]}")
printf '%s\n' "$trino_chart" "$airflow_chart"

log "Platform (terraform/platform)"
# Secrets from .env, as ephemeral variables: Terraform sends them to the cluster and keeps
# none of them in a plan file or its state. The apply needs them again.
export TF_VAR_s3_access_key="${S3_ACCESS_KEY:?set S3_ACCESS_KEY in .env}"
export TF_VAR_s3_secret_key="${S3_SECRET_KEY:?set S3_SECRET_KEY in .env}"
export TF_VAR_airflow_db_password="${AIRFLOW_DB_PASSWORD:?set AIRFLOW_DB_PASSWORD in .env}"
export TF_VAR_airflow_jwt_secret="${AIRFLOW_JWT_SECRET:?set AIRFLOW_JWT_SECRET in .env}"
export TF_VAR_airflow_fernet_key="${AIRFLOW_FERNET_KEY:-}"
export TF_VAR_airflow_admin_password="${AIRFLOW_ADMIN_PASSWORD:?set AIRFLOW_ADMIN_PASSWORD in .env}"
export TF_VAR_airflow_admin_user="${AIRFLOW_ADMIN_USER:-airflow}"
tf platform init -input=false > /dev/null
tf platform plan -input=false -no-color -out=tfplan \
  -var "airflow_image_tag=$code_hash" \
  -var "trino_chart=$trino_chart" \
  -var "airflow_chart=$airflow_chart" | grep -E '^(Plan:|No changes)'
tf platform apply -input=false tfplan
NS=$(tf platform output -raw namespace)

log "Waiting for Airflow"
# The apply waited for everything else, the bucket Job included.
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
