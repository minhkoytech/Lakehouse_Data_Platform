# Setup and reference

How to run each part of the platform on one machine, what is on which port, and what to do
when something does not start. The Kubernetes setup has its own page:
[kubernetes.md](kubernetes.md).

## Prerequisites

- Docker Desktop with the WSL 2 backend (Windows), or Docker Engine with Compose v2.
- At least 16 GB of RAM for Docker (20 GB recommended). On Windows, put this in
  `%UserProfile%\.wslconfig`, then run `wsl --shutdown`:

  ```ini
  [wsl2]
  memory=20GB
  ```

- About 10 GB of free disk for images. The first Spark build downloads about 600 MB of jars,
  mostly the AWS SDK bundle.
- For Kubernetes only: [kind](https://kind.sigs.k8s.io/) and
  [Terraform](https://developer.hashicorp.com/terraform) 1.11 or later (Windows: `winget
  install Kubernetes.kind Hashicorp.Terraform`), and kubectl, which Docker Desktop includes.

## Quick start: the batch lakehouse

```bash
cp .env.example .env      # then change the secrets (PowerShell: Copy-Item .env.example .env)
docker compose build
docker compose up -d
docker compose ps         # wait until airflow-apiserver is healthy (1-2 min on first start)
```

## Smoke test

The `platform_smoke_test` DAG checks the buckets, writes an Iceberg table through Spark Connect
with an idempotent `MERGE`, and reads it back through Trino. To run it, open Airflow, unpause
the DAG and trigger it. You can also run it from the CLI:

```bash
docker compose exec airflow-scheduler airflow dags unpause platform_smoke_test
docker compose exec airflow-scheduler airflow dags trigger platform_smoke_test
```

Then query the table yourself:

```bash
docker compose exec trino trino --catalog lake --execute "SELECT * FROM platform.smoke_test"
```

## Streaming, observability and lineage

The e-wallet services are in the profile `stream`: see
[Run it](wallet-streaming.md#run-it). With metrics, alerts and lineage as well:

```bash
docker compose --profile stream --profile obs --profile lineage up -d
```

## Profiles

`COMPOSE_PROFILES` in `.env` decides which optional services start:

- Empty: only the core services (storage, catalog and Trino).
- `batch`: core plus Spark and Airflow. This is the default.
- `stream`: the e-wallet services (Postgres, Redpanda, Console, Debezium, generator, Flink,
  ClickHouse, Grafana). Use `COMPOSE_PROFILES=batch,stream` to run both projects.
- `obs`: Prometheus, Alertmanager, the exporters and Grafana, for metrics and alerts on the
  others.
- `lineage`: Marquez, its database and UI, and `lineage-init`. Airflow and dbt send their
  lineage there whenever it runs; without it they log a warning and carry on.

## Services and ports

| Service | Role | From your machine |
|---|---|---|
| `object-store` | RustFS, S3-compatible storage. Buckets: `raw`, `warehouse` | S3 API http://localhost:9000, console http://localhost:9001 |
| `iceberg-rest` | Iceberg REST catalog, SQLite-backed | http://localhost:8181/v1/config |
| `trino` | SQL engine for the Iceberg catalog `lake` | http://localhost:8090 |
| `spark` | Spark Connect server with Iceberg and S3A | `sc://localhost:15002`, UI http://localhost:4040 |
| `airflow-*` | API server and UI, scheduler, DAG processor, Postgres metadata DB | http://localhost:8080 |
| `wallet-db` | E-wallet Postgres (profile `stream`), logical replication on | `localhost:5433`, user `wallet` |
| `redpanda` | Kafka API broker with a Confluent-compatible schema registry | Kafka `localhost:19092`, registry http://localhost:18081 |
| `redpanda-console` | Topics, messages (Avro decoded) and schemas in the browser | http://localhost:8085 |
| `debezium` | Kafka Connect with the Debezium Postgres connector; its healthcheck restarts a stalled worker | REST http://localhost:8083 |
| `wallet-generator` | Synthetic wallet traffic, 20 operations per second by default | |
| `flink-*` | Flink 1.20 session cluster: CDC to Iceberg, analytics feed and fraud rules jobs | UI http://localhost:8082 |
| `clickhouse` | Real-time analytics store, reads the feed topic with its Kafka engine | HTTP http://localhost:8123, native `localhost:9004` |
| `grafana` | Real-time payments and platform health dashboards (anonymous read-only; admin login in `.env`) | http://localhost:3000 |
| `prometheus`, `alertmanager` | Metrics, SLO and component alerts, routing and inhibition (profile `obs`) | http://localhost:9090, http://localhost:9093 |
| `postgres-exporter`, `data-exporter` | Replication slot metrics; data freshness, end-to-end latency, Iceberg tables, contract results | scraped by Prometheus |
| `marquez`, `marquez-web` | OpenLineage backend and lineage graph UI (profile `lineage`) | API http://localhost:5000, UI http://localhost:3001 |
| `lineage-init` | Sends the lineage of the streaming jobs, declared in `lineage/streaming.yml` | |

Logins are in `.env`: the S3 keys for the RustFS console, and `AIRFLOW_ADMIN_USER` /
`AIRFLOW_ADMIN_PASSWORD` for Airflow.

## Spark from your laptop

```bash
pip install -r requirements-dev.txt
python -c "from jobs.common.spark import get_spark; get_spark().sql('SHOW NAMESPACES').show()"
```

## Repository layout

```text
airflow/dags/        DAGs
jobs/                Spark job code (runs through Spark Connect), wallet reconciliation
infra/spark/         Spark image and spark-defaults.conf
infra/trino/         Trino catalog config
infra/airflow/       Airflow image, extra Python packages and a dbt virtualenv
dbt/                 dbt project: silver and gold models, tests
benchmarks/          batch query benchmarks; streaming failure drills and load test (streaming.md)
wallet/              e-wallet schema, traffic generator with fraud scenarios, fraud evaluation,
                     Debezium connector config
wallet/drills/       failure drills, alerting drills, the stepped load test (run from the host),
                     schema evolution SQL
infra/debezium/      Kafka Connect image: Debezium, the Confluent Avro converter, liveness probe
infra/flink/         Flink image (Kafka, Avro-Confluent, Iceberg jars), job SQL, a script that
                     submits the jobs and resubmits lost ones from their checkpoints
infra/clickhouse/    ClickHouse schema: Kafka engine, materialized views, read-only user
infra/grafana/       Grafana image with the ClickHouse plugin, provisioning, dashboard JSON
infra/prometheus/    scrape config, recording and alert rules, promtool unit tests
infra/alertmanager/  routing (page or ticket) and inhibition
infra/marquez/       Marquez config
observability/       data exporter: freshness, latency, Iceberg tables, contract results
lineage/             streaming lineage as code (streaming.yml) and the script that sends it
contracts/           data contracts (ODCS) and the breaking-change check
k8s/                 Kubernetes: kind cluster config, up/smoke/down scripts
terraform/cluster/   Terraform: the kind cluster
terraform/platform/  Terraform: secrets, k8s/base (server-side apply), the Airflow and Trino charts
k8s/base/            Kustomize manifests: RustFS, bucket Job, Iceberg REST, Spark Connect and its
                     RBAC, Airflow's Postgres
k8s/helm/            values for the official Airflow and Trino charts
k8s/images/          Airflow image with the DAGs, jobs, dbt project and contracts baked in
docs/                one page per area: setup, batch-pipeline, wallet-streaming, observability,
                     runbooks, kubernetes, terraform, design-decisions
docs/images/         screenshots used in the README and the docs
tests/               unit tests and DAG integrity tests (run in CI)
.github/workflows/   CI: ruff, compose validation, dbt parse, tests, promtool and amtool,
                     data contracts, Terraform (fmt, validate, tflint, test), a kind
                     cluster with the smoke test
```

## Troubleshooting

- **A service keeps restarting.** Read its logs with `docker compose logs -f <service>`.
- **A port is already in use.** Change the host port in `docker-compose.yml`: the middle number
  in `127.0.0.1:HOST:CONTAINER`.
- **The Spark build fails with "HADOOP_VERSION ... does not match".** The Spark base image
  changed. Update `HADOOP_VERSION` and `AWS_SDK_VERSION` in `infra/spark/Dockerfile`.
- **Start from scratch.** `docker compose down -v` deletes every volume, and with them all data.
- **Creating the kind cluster fails with "port is already allocated".** The Compose stack
  still holds the ports: `docker compose stop`, then run `k8s/up.sh` again.
- **Creating the kind cluster fails because it already exists.** A cluster made outside
  Terraform (for example by an older `k8s/up.sh`) is not in its state: delete it with
  `kind delete cluster --name lakehouse`, then run `k8s/up.sh`.
- **A pod on Kubernetes is not starting.** `kubectl -n lakehouse describe pod <pod>` shows why
  (image, memory, volume); `kubectl -n lakehouse logs <pod>` shows its log.
