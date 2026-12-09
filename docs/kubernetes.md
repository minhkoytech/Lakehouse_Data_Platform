# The batch lakehouse on Kubernetes

The batch half of the platform also runs on Kubernetes: the GH Archive pipeline (raw → bronze
→ dbt silver and gold) on a local [kind](https://kind.sigs.k8s.io/) cluster. Airflow and
Trino come from their official Helm charts; storage, the catalog and Spark are plain
manifests (Kustomize). Terraform deploys all of it ([terraform.md](terraform.md)). Nothing in
`airflow/dags/`, `jobs/` or `dbt/` changed to get there.

```bash
cp .env.example .env    # if you have not already; set the secrets
docker compose stop     # same host ports, and the memory is needed
k8s/up.sh               # Terraform: the cluster, then secrets, manifests and charts; images in between
k8s/smoke.sh            # platform_smoke_test through the KubernetesExecutor
k8s/down.sh             # delete the cluster and its data
```

Needs Docker, kind, kubectl and Terraform (on Windows: `winget install Kubernetes.kind
Hashicorp.Terraform`; kubectl comes with Docker Desktop), and a 16 GB Docker VM: the pods
peak at about 11 GB. The UIs are on the same ports as with Compose: Airflow on 8080, Trino
on 8090, RustFS on 9001, the Spark UI on 4040. `k8s/up.sh` is safe to run again after any
change: with nothing changed, Terraform plans no change and nothing restarts.

## What runs where

```mermaid
flowchart LR
  subgraph ns["namespace lakehouse (kind, one node)"]
    direction LR
    subgraph af["Airflow (chart)"]
      sch[scheduler] -->|one pod per task| tp["task pods<br/>download · load · check<br/>dbt source freshness · dbt build"]
      api[api-server]
      dp[dag-processor]
    end
    tp -->|Spark Connect| drv["spark<br/>(driver)"]
    drv -->|starts and stops| ex["executor pods<br/>0 to 2"]
    tp -->|SQL, dbt| tc["Trino coordinator"] --> tw["Trino worker"]
    drv & ex & tw --> rest[iceberg-rest]
    drv & ex & tw & tp --> s3[("object-store<br/>RustFS")]
    tp -. task logs .-> s3
    sch & api --> db[(airflow-db)]
  end
```

| | Docker Compose | Kubernetes |
|---|---|---|
| Object storage | `object-store` container | StatefulSet with a volume (`k8s/base/object-store.yaml`) |
| Buckets | `storage-init` container | Job, replaced when its manifest changes |
| Iceberg REST catalog | container, SQLite on a volume | Deployment, one replica, `Recreate` updates, SQLite on a volume |
| Spark | Spark Connect, `local[*]`: executors are threads in one JVM | Spark Connect server pod is the driver; executors are pods it starts on demand (0 to 2) |
| Trino | one node | chart `trino/trino`: a coordinator and a worker |
| Airflow | LocalExecutor, three containers | chart `apache-airflow/airflow`, KubernetesExecutor: a pod per task |
| DAG and job code | bind mounts | baked into the Airflow image; the tag is a hash of the code |
| Task logs | a volume | the `airflow-logs` bucket (remote logging) |
| Secrets | `.env` | Kubernetes Secrets, created from `.env` by Terraform (write-only) |

## Design decisions

- **Same names, so the same code.** Each Service has the name the Compose service has
  (`object-store`, `iceberg-rest`, `spark`, `trino`), and every Airflow pod gets the same
  environment variables. DNS does the rest: `sc://spark:15002` and `http://iceberg-rest:8181`
  resolve inside the namespace as they do on the Compose network. `tests/test_k8s.py` keeps
  the two in step: names, host ports, image versions, and the Iceberg and S3A settings of
  both `spark-defaults.conf` files.
- **KubernetesExecutor.** Each task instance gets its own pod with its own memory limit, and
  nothing runs between tasks: no idle Celery workers, no Redis. A task that leaks memory or
  crashes takes down only its pod. The price is startup time: 8 to 16 seconds from queued to
  running while the pod starts and the task runner imports Airflow and the DAG, and up to
  34 seconds when a dozen pods start at once. That is fine for hourly batches of tasks that
  run for a minute; for many tasks of a few seconds, CeleryExecutor (or the
  CeleryKubernetesExecutor) would waste less time.
- **Spark executors are pods, and only while there is work.** The Spark Connect server runs
  in client mode with `spark.master=k8s://https://kubernetes.default.svc:443`. Dynamic
  allocation starts executor pods when a query has tasks (up to 2) and stops them after a
  minute idle, or two minutes if they hold shuffle files (there is no external shuffle
  service). Each executor pod is owned by the driver pod, so restarting the server cleans
  up its executors. The driver's service account may manage pods, services and config maps
  in its namespace and nothing else.
- **The code is in the image.** A task pod has no bind mount, so the DAGs, `jobs/`, `dbt/`
  and `contracts/` are copied into an image built on top of the Compose one
  (`k8s/images/airflow.Dockerfile`). Its tag is a hash of that code and of the base image:
  every pod runs exactly the code of its tag, a change rolls Airflow onto a new tag, and
  going back is running `up.sh` on the previous commit. git-sync would be one more moving part, and pods could
  run different commits for a while.
- **Task logs in object storage.** The KubernetesExecutor deletes each task's pod, and with
  it the local log file, so Airflow writes task logs to the `airflow-logs` bucket. The UI
  reads them from there.
- **Helm does not wait for Airflow.** The chart migrates the database in a post-install
  hook, and the Airflow pods wait for the migration; waiting for the pods first would never
  finish. `up.sh` waits on the rollouts after Terraform's apply.
- **Secrets never touch the repository.** Terraform creates them from `.env`, and keeps them
  out of its own state too ([terraform.md](terraform.md)). Keys left empty there (the Fernet
  key) are generated once and kept, because a new Fernet key would make the connections
  already stored in the database unreadable.
- **Memory is set explicitly, everywhere.** Every container has a memory limit, and requests
  set near what it was measured to use: the scheduler places pods by requests, and with the
  first, generous ones (92% of the node reserved) the second Spark executor waited in
  `Pending` while three loads ran. Now three loads and both executors fit together on a 16 GB
  Docker VM, or a 4-CPU CI runner. The Trino worker, which does the heavy work, has a memory
  request equal to its limit.

## What the first run found

- **Trino's heap cannot be 80% of the pod.** With 2560 MB of heap in a 3 GiB pod, as in the
  Compose setup's 80% rule, the worker was OOMKilled five times during dbt builds; with
  2800 MB in 4 GiB, once more. Each time the log showed a full heap just before. The JVM needs
  about 1.5 GB outside the heap: up to 512 MB of code cache (set by the chart), metaspace,
  G1's own structures, thread stacks and direct buffers for exchanges and Parquet writes. The
  worker now has 2400 MB of heap in 4 GiB (60%), with 1600 MB per query. Nothing had to be
  rerun by hand: the failed checks passed on retry, and two dbt runs that failed on both
  attempts were covered by the next one, queued by a later asset event, because the
  incremental models select by load time and so pick up everything not yet built.
- **Spark's driver logs an error at every start that is not one.** In client mode the driver
  waits one second for its own pod to be Ready, which it cannot be before Spark Connect
  listens, so the log shows `Timed out waiting for [1000] milliseconds for [Pod]`. The
  server carries on, and executors still get the pod as their owner.
- **A failed task's pod is deleted anyway.** `delete_worker_pods_on_failure=False` keeps
  pods that fail as pods (OOMKilled, image errors). A task that raises still exits cleanly
  after reporting its state, so its pod goes; its log stays in the bucket.
- **Docker Desktop's containerd image store and kind do not get along.** `kind load
  docker-image` cannot import multi-platform images from it, and its "already on the node"
  check compares two different digests, so it copied 2.5 GB of images on every run. `up.sh`
  saves public images for one platform, checks the node itself before loading, and builds
  without provenance attestations, whose timestamp gave every cached build a new ID.
- **Charts are cached.** The Airflow chart index points at archive.apache.org, which timed
  out twice in a row during this work. `up.sh` downloads each chart once into
  `~/.cache/lakehouse-platform/charts`, falling back to the Apache CDN.

## End-to-end run

Run on the laptop (Docker Desktop with a 16 GB VM, one kind node): 12 hours of GH Archive
data (2024-01-15 14:00 to 22:00 and 2024-01-16 00:00 to 02:00, 2.8 million events),
backfilled three hours at a time, plus two recent hours that the hourly schedule ingested on
its own once the DAG was unpaused.

```bash
A="kubectl -n lakehouse exec deploy/airflow-scheduler -c scheduler -- airflow"
$A dags unpause gharchive_ingest      # also starts the hourly schedule from the current hour
$A dags unpause gharchive_transform
$A backfill create --dag-id gharchive_ingest --max-active-runs 3 \
  --from-date 2024-01-16T00:00:00+00:00 --to-date 2024-01-16T02:00:00+00:00
```

The last batch, with the final settings (2024-01-16 00:00 to 02:00, 639,953 events). Three
DAG runs ran side by side, and each checked hour queued a dbt run through the
`bronze_gh_events` asset:

| Step | Pods | Time per task | From queued to running |
|---|---|---|---|
| download (hour to `raw`) | 3 task pods | 19 to 34 s | 10 to 11 s |
| load (Spark: raw to bronze) | 3 task pods, 2 executor pods | 39 to 53 s | 11 to 12 s |
| check (Trino) | 3 task pods | 1 to 3 s | 10 to 13 s |
| dbt source freshness | 2 task pods | 6 to 9 s | 8 to 12 s |
| dbt build (silver and gold, 36 models and tests) | 2 task pods | 27 to 64 s | 9 to 10 s |

- **Four minutes from backfill to gold.** The backfill was created at 05:49:22 and the second
  dbt run finished at 05:53:30. The batch before (2024-01-15 20:00 to 22:00, 647,241 events)
  took 5 minutes 19 seconds.
- **Every layer agrees.** 2,830,453 events in `bronze.gh_events`, the same number in
  `silver.silver_events`, and the same again summed over `gold.gold_event_type_daily`.
- **Every task passed on its first try** in the last two batches. In the first two, the
  Trino worker was OOMKilled six times (above); the data still came through without a manual
  rerun.
- **Executors came and went.** At most two executor pods, started when the first load reached
  Spark and gone within two minutes of the last one; between batches the server held no
  executor at all.
- **Memory.** Measured during a batch, with three loads and an executor running, the pods
  used 10.6 GiB together: the Trino worker 3.3 GiB, the coordinator 1.5 GiB, the Spark
  driver 1.1 GiB, RustFS 0.9 GiB, the executor 0.6 GiB, and about 330 MiB per task pod.

## CI

The `kubernetes` job in `.github/workflows/ci.yml` runs the same `k8s/up.sh` on a fresh kind
cluster in GitHub Actions, then `k8s/smoke.sh`: the `platform_smoke_test` DAG must succeed,
with each of its three tasks in its own pod and the Spark write on at least one executor
pod. On failure it prints the pods, recent events and the logs of every component.

## Not production

- **One node, one replica of everything.** A real cluster would spread Trino workers and
  Spark executors over nodes, and run the scheduler and API server twice.
- **The catalog is SQLite on a volume.** Apache Polaris, Lakekeeper or Glue would replace it,
  as in the Compose setup.
- **Secrets are plain Kubernetes Secrets.** In production they would come from Vault or a
  cloud secret manager through the External Secrets Operator.
- **No ingress, TLS, NetworkPolicies or autoscaling.** The ports are NodePorts bound to
  127.0.0.1 by kind.
- **Batch only.** The streaming half (Postgres, Debezium, Redpanda, Flink, ClickHouse) and the
  observability and lineage services still run on Compose.
