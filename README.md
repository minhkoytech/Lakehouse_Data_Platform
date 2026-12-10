# Lakehouse Data Platform

[![CI](https://github.com/minhkoytech/Lakehouse_Data_Platform/actions/workflows/ci.yml/badge.svg)](https://github.com/minhkoytech/Lakehouse_Data_Platform/actions/workflows/ci.yml)

A data platform that runs on one laptop and is built, broken and measured like a production
one. Two pipelines share an Apache Iceberg lakehouse:

- **Batch:** every public GitHub event, hourly, from raw files to tested gold tables
  (Spark, dbt, Trino, Airflow).
- **Streaming:** an e-wallet's Postgres changes, captured and turned into live payment
  metrics and fraud alerts within seconds (Debezium, Kafka, Flink, ClickHouse, Grafana).

![Real-time payments dashboard: volume, success rate, latency and fraud alerts](docs/images/wallet-realtime-dashboard.png)

## Measured results

All on one laptop (32 GB of RAM, about 15 GB of it for Docker).

| What | Result | How it was measured |
|---|---|---|
| One day of 2024 GitHub data, raw file to gold | 5.2 million events in 20 minutes | [benchmarks](benchmarks/README.md) |
| Payment committed in Postgres to row in ClickHouse | p95 under 2 s, from 50 up to 1,367 transactions per second | [load test](benchmarks/streaming.md) |
| Six components taken down one at a time, 60 s each, under traffic | nothing lost, nothing duplicated: 16 of 16 reconciliation checks equal after each | [failure drills](docs/wallet-streaming.md#failure-drills) |
| Debezium frozen, or ClickHouse stopped, to the right alert | 213 s and 150 s, with one page per incident | [alerting drills](docs/observability.md#alerting-drills-time-to-detect) |
| No cluster to the batch lakehouse running on Kubernetes | 13 minutes with one command, images already built | [Terraform](docs/terraform.md#what-the-first-run-found) |

## Architecture

```mermaid
flowchart TB
    subgraph batch["Batch: GitHub events, every hour"]
        direction LR
        GH["GH Archive"] --> RAW[("raw files<br/>RustFS, S3 API")]
        RAW -- "Spark" --> BR[("bronze<br/>Iceberg")]
        BR -- "dbt on Trino" --> GOLD[("silver and gold<br/>Iceberg")]
    end
    subgraph stream["Streaming: e-wallet, within seconds"]
        direction LR
        PG[("Postgres")] -- "Debezium, Avro" --> K["Kafka API<br/>(Redpanda)"]
        K --> FL["Flink<br/>3 SQL jobs"]
        FL -- "upserts every 30 s,<br/>PII masked" --> ICE[("lake.wallet<br/>Iceberg")]
        FL -- "payments, fraud alerts" --> CH[("ClickHouse")]
        CH --> GR["Grafana"]
    end
    batch -. "runs and checks every step" .- AF["Airflow"]
    AF -. "daily: Postgres = Iceberg = ClickHouse?" .- stream
```

Around both: Prometheus and Alertmanager for metrics and SLO alerts, OpenLineage and Marquez
for lineage, data contracts (ODCS) tested in CI and hourly. The batch half also runs on
Kubernetes (Airflow and Trino from their official Helm charts, Spark executors as pods),
deployed with Terraform.

## What breaking it on purpose found

The drills, load tests and first real runs turned up problems the unit tests had not:

- **Debezium said RUNNING for 25 minutes while no data moved.** After a Postgres restart the
  connector looked healthy and the replication slot kept growing. It now has a liveness probe
  that checks for progress, and the alerts measure the data, not only the processes.
  ([failure drills](docs/wallet-streaming.md#failure-drills))
- **The latency metric went blind during an outage.** It ignored every transaction that
  arrived more than five minutes late, which are the ones an SLO is for.
  ([alerting drills](docs/observability.md#alerting-drills-time-to-detect))
- **Iceberg kept 2.2 GB of metadata for 0.34 GB of data.** A commit every 30 seconds, each
  listing every earlier snapshot.
  ([Iceberg metadata](docs/observability.md#iceberg-metadata-of-the-streaming-tables))
- **Trino was killed for memory on Kubernetes** with the heap setting that worked on Compose:
  the JVM needs about 1.5 GB outside its heap.
  ([Kubernetes](docs/kubernetes.md#what-the-first-run-found))
- **Terraform reported "No changes" after a hand edit in the cluster.** The provider could not
  see it, so it was replaced. ([Terraform](docs/terraform.md#what-the-first-run-found))

## Quick start

Needs Docker with at least 16 GB of RAM ([prerequisites](docs/setup.md#prerequisites)).

```bash
cp .env.example .env      # then change the secrets
docker compose build
docker compose up -d      # the batch lakehouse; Airflow is on http://localhost:8080
docker compose exec airflow-scheduler airflow dags unpause platform_smoke_test
docker compose exec airflow-scheduler airflow dags trigger platform_smoke_test
```

Then [start the streaming half](docs/wallet-streaming.md#run-it), or
[deploy the batch half to Kubernetes](docs/kubernetes.md) with `k8s/up.sh`. Ports, profiles,
repository layout and troubleshooting are in [docs/setup.md](docs/setup.md).

## Documentation

| Page | What is in it |
|---|---|
| [Setup and reference](docs/setup.md) | Running each part, ports, profiles, repository layout, troubleshooting |
| [Batch pipeline](docs/batch-pipeline.md) | Idempotent hourly loads, incremental dbt models, SCD Type 2, compaction |
| [Streaming pipeline](docs/wallet-streaming.md) | CDC, exactly-once into Iceberg, fraud rules, reconciliation, drills, load test |
| [Observability](docs/observability.md) | SLIs on the data, SLOs, alerts, lineage, data contracts; [runbooks](docs/runbooks.md) |
| [Kubernetes](docs/kubernetes.md) | KubernetesExecutor, Spark executors as pods, sizing, an end-to-end run |
| [Terraform](docs/terraform.md) | Two configurations, no secret in plans or state, drift, tests |
| [Design decisions](docs/design-decisions.md) | Why each tool, and what it costs |
| [Data contracts](contracts/README.md) | The contracts and how a breaking change is caught |
| Benchmarks | [Batch](benchmarks/README.md), [streaming](benchmarks/streaming.md) |

## Limits

- **One machine.** One Kafka broker, one Trino worker, one replica of everything, and an
  Iceberg catalog on SQLite. The docs say what would replace each part in production.
- **The wallet traffic is synthetic.** The fraud rules catch every injected pattern and stay
  quiet on ordinary traffic; that says nothing about their precision on real fraud.
- **CI does not run the streaming path end to end.** It checks its configuration, alert rules,
  contracts and unit tests; the drills and the load test run by hand on the laptop. The batch
  path does get a smoke test in CI, on a fresh Kubernetes cluster.
- **Only the batch half runs on Kubernetes**, on a local kind cluster with local Terraform
  state.

## License

[MIT](LICENSE)
