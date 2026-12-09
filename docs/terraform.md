# Terraform: the Kubernetes deployment as code

The batch lakehouse on Kubernetes ([kubernetes.md](kubernetes.md)) is deployed by Terraform:
one configuration creates the kind cluster, a second one everything inside it. `k8s/up.sh`
runs both, and builds the images in between. The commands have not changed:

```bash
docker compose stop     # same host ports, and the memory is needed
cp .env.example .env    # if you have not already; set the secrets
k8s/up.sh               # terraform/cluster, images, charts, terraform/platform
k8s/smoke.sh            # platform_smoke_test: a pod per task, the Spark write on executor pods
k8s/down.sh             # destroy the cluster and its data
```

Needs Terraform 1.11 or later (on Windows: `winget install Hashicorp.Terraform`), with
Docker, kind and kubectl as before. Helm is no longer needed: Terraform's Helm provider
installs the charts.

To see what a change would do before applying it, plan the platform on its own:

```bash
cd terraform/platform
terraform plan -var airflow_image_tag=<tag> -var trino_chart=<path> -var airflow_chart=<path>
```

(`k8s/up.sh` prints the tag and the chart paths; the secrets come from `.env` as `TF_VAR_*`.)

## Layout

```text
terraform/
  cluster/     kind_cluster, built from k8s/kind-cluster.yaml
  platform/    secrets, the manifests of k8s/base (server-side apply), Trino and Airflow (Helm)
  .tflint.hcl  lint rules for both
```

```mermaid
flowchart LR
  subgraph up["k8s/up.sh"]
    C["terraform/cluster<br/>plan, check, apply"] --> I["build images<br/>load into the node"]
    I --> H["download charts<br/>check SHA-256"]
    H --> P["terraform/platform<br/>plan, apply"]
    P --> W["wait for the<br/>Airflow rollouts"]
  end
  Y["k8s/kind-cluster.yaml"] -.-> C
  B["k8s/base (kustomize)"] -.-> P
  V["k8s/helm/*-values.yaml"] -.-> P
  E[".env"] -. "TF_VAR_*, ephemeral" .-> P
```

The cluster's state is in `terraform/cluster/terraform.tfstate`, the platform's in
`terraform/platform/terraform.tfstate`; both are local and ignored by git.

## Design decisions

- **Two configurations, not one.** A provider cannot be configured from a resource created
  in the same run: to plan the objects inside the cluster, the Kubernetes and Helm providers
  need a cluster to talk to. So `terraform/cluster` comes first, and `terraform/platform`
  reads its outputs (`terraform_remote_state`). It also splits two lifecycles: the cluster
  changes almost never, and replacing it deletes every volume, while the platform changes
  with each commit. A platform apply cannot touch the cluster.
- **Terraform owns what is in the cluster; the script owns build artefacts.** The images
  are built from this tree and loaded into the node, and the chart archives are downloaded
  and checked against pinned SHA-256 digests (the ones in each chart repository's index).
  The kind provider has a `kind_load` resource, but it runs `docker save` without
  `--platform`, which fails with Docker Desktop's containerd image store, and it tracks an
  image by name, so a rebuilt image with the same tag would not be loaded again.
- **The same files as before.** `k8s/kind-cluster.yaml` is decoded with `yamldecode` into
  the provider's schema; `k8s/base` is built with kustomize and applied object by object;
  the charts get the values files in `k8s/helm`. Nothing is written twice, and
  `tests/test_k8s.py` keeps checking those files against `docker-compose.yml`.
- **`k8s/base` object by object, with server-side apply.** Each object is a
  `kubectl_manifest` (alekc/kubectl) addressed by its kind and name, so a plan names each
  object that changes, an object deleted from `k8s/base` is deleted from the cluster, and
  adding one moves no other. Drift is checked with a server-side dry run, as `kubectl diff`
  does: a change made by hand shows up in the plan, and the next apply takes the field back
  (`force_conflicts`). Only the `storage-init` Job is replaced when it changes (its pod
  template is immutable), and the apply waits for it to finish, so the buckets exist before
  Airflow starts. Airflow's chart is installed after Trino's.
- **No secret in a plan or in the state.** The secrets from `.env` are ephemeral variables
  (Terraform 1.10), passed only to write-only arguments (`data_wo` of `kubernetes_secret_v1`,
  Terraform 1.11). Airflow's own keys (Fernet, API secret), when `.env` leaves them empty,
  come from the ephemeral `random_bytes`. Write-only values are sent when a secret is
  created and again only when `secrets_revision` increases: after changing a secret in
  `.env`, run `k8s/up.sh` with `TF_VAR_secrets_revision=2` (then 3...). The price:
  Terraform cannot see when a secret in the cluster no longer matches `.env`.
- **Airflow's own keys are written once.** A new revision rewrites the secrets that come
  from `.env`, but not the Fernet and API keys: a generated key would be replaced by a new
  random one, and a new Fernet key makes the connections stored in Airflow's database
  unreadable. Rotating it is Airflow's own procedure (`airflow rotate-fernet-key` with both
  keys set), not a side effect of changing a password. The first version rewrote all seven
  secrets on a new revision; a `terraform test` run now checks that it does not.
- **The admin password is a Secret, not a Helm value.** The chart takes it as a value
  (`createUserJob.defaultUser.password`). The Helm provider has a write-only `set_wo`, but
  it sends those values only when `set_wo_revision` increases (read in the provider's code
  before the first apply): every other upgrade would render the create-user job with the
  chart's default, `admin`. Harmless while the user exists; the admin of a new database
  would get that password. The values file now points the create-user job at the
  `airflow-admin` secret instead (Kubernetes replaces `$(VAR)` in its arguments), and the
  Helm release holds no secret at all.
- **A plan that replaces the cluster stops `up.sh`.** kind cannot change a cluster in place,
  so a change to `k8s/kind-cluster.yaml` (a new port, say) plans a new cluster, and the old
  one goes with its data. `up.sh` saves the plan, refuses one that deletes the cluster, and
  applies exactly the saved plan otherwise. Replacing the cluster is `k8s/down.sh`, then
  `k8s/up.sh`.
- **Pinned and locked.** Every provider is pinned to an exact version, and the lock files
  hold the provider hashes for Linux (CI), Windows and macOS. CI runs `terraform init
  -lockfile=readonly`, so a provider that does not match the lock file fails the build.
- **`down.sh` destroys only the cluster.** Everything in `terraform/platform`'s state lived
  inside the cluster, so that state is deleted rather than destroyed object by object.

## Tests and CI

- **`terraform test`** in each configuration, with every provider mocked: no cluster, no
  network, a few seconds.
  - `terraform/cluster`: the cluster follows `k8s/kind-cluster.yaml`, its kubeconfig goes to
    `~/.kube/config`, and every host port listens on 127.0.0.1 only (without
    `listen_address`, kind binds 0.0.0.0, and the object store, Trino and Spark Connect
    would be open to the network).
  - `terraform/platform`: each object of `k8s/base` is addressed by kind and name, goes
    through server-side apply with drift checked by a dry run, and only the Job is replaced
    on change; everything goes to the namespace of `k8s/base`; the seven secrets are written
    only through `data_wo`, and a new revision leaves Airflow's own keys alone; no Helm
    value carries a password; Airflow runs the image built from this tree, and Helm does not
    wait for its pods (it would never finish); the variables reject a tag that is not a code
    hash, and `secrets_revision` 0 (at which the provider writes nothing).
- **`tests/test_terraform.py`** (pytest, without Terraform): every secret that the manifests,
  the chart values and Spark's executors read is one Terraform creates, and nothing more;
  every secret variable is ephemeral, and `up.sh` passes each one; `up.sh` no longer applies
  anything itself; providers are pinned and locked for three platforms; state and plan files
  are ignored by git.
- **CI.** A new `terraform` job runs `fmt -check`, `validate`, tflint and `terraform test`
  for both configurations. The `kubernetes` job installs Terraform instead of Helm and runs
  `k8s/up.sh` and `k8s/smoke.sh` on a fresh kind cluster, as before.

## What the first run found

Measured on the laptop (Docker Desktop, 16 GB VM).

- **The first provider for `k8s/base` did not see changes made by hand.** It was
  kbst/kustomization. With `AWS_REGION` in the `s3-client` ConfigMap changed by `kubectl
  patch`, the plan said "No changes", and the wrong region stayed: that provider compares
  against the `last-applied-configuration` annotation, which only `kubectl apply` writes.
  With alekc/kubectl and a server-side dry run, the same edit shows in the plan:

  ```text
  # kubectl_manifest.base["ConfigMap/s3-client"] will be updated in-place
    ~ drift = <<-EOT
          data:
            AWS_REGION: <drift>
      EOT -> (known after apply)
  ```

- **Server-side apply then refused to take the field back.** The apply stopped with
  `conflict with "kubectl-patch" using v1: .data.AWS_REGION`: the API server records which
  manager owns each field, and the hand edit had made `kubectl-patch` its owner. With
  `force_conflicts`, the next `up.sh` restored `us-east-1`, and `terraform` owns the field
  again.
- **The first start restarted two pods.** Trino and Airflow were installed in parallel, and
  with the database migration running too, Airflow's scheduler and API server missed their
  startup probes on the fresh node and restarted once. Airflow now waits for Trino, as the
  old script did: no restart on the next fresh cluster, and Airflow's release took 50
  seconds instead of 1 minute 50.
- **The guard holds.** With one more host port in `k8s/kind-cluster.yaml`, the plan read
  `kind_cluster.this must be replaced` (1 to add, 1 to destroy); `up.sh` printed it and
  stopped, and the cluster was left alone.
- **The kind provider copied the cluster's admin credentials into the repository.** With no
  `kubeconfig_path`, it writes the kubeconfig where kind always does (`~/.kube/config`) and,
  on every refresh, a copy to `<name>-config` in the working directory:
  `terraform/cluster/lakehouse-config`, next to the code, holding the admin's key. It showed
  up in `git status` as a new file. `kubeconfig_path` is now set to `~/.kube/config`, a
  `terraform test` run checks it, and `.gitignore` covers such copies.
- **No secret on disk.** After the apply, the seven secret values in the cluster were
  searched for in both state files, their backups and every file inside both saved plans:
  none of the 23 contained one. (The eighth value, the object store's access key, is the
  word `lakehouse`, which is also the namespace's name.) Airflow accepted the admin
  password from `.env` (HTTP 201) and refused the chart's default (401).
- **Timings.** From no cluster to Airflow ready: 13 minutes, most of them copying about
  10 GB of images into the new node; the cluster itself took 40 seconds, Spark Connect and
  Trino 22 seconds each, Airflow 50 seconds. With nothing changed, `up.sh` takes 21 to 25
  seconds and both plans say "No changes". `down.sh` takes 13 seconds.
- **The pipeline runs as before.** `k8s/smoke.sh` passed on the Terraform-deployed cluster:
  `platform_smoke_test` succeeded with three task pods and two Spark executor pods.

## Not production

- **Local state.** Fine for one laptop and for CI's throwaway cluster. A team would keep it
  in a remote backend with locking and encryption (for example S3 with `use_lockfile`), and
  restrict who can read it: the cluster's state holds the cluster admin's key.
- **Secrets from `.env`.** In production they would come from Vault or a cloud secret
  manager, synced into the cluster by the External Secrets Operator, and Terraform would
  manage the sync rather than the values.
- **kind.** The platform configuration only needs a kubeconfig: pointed at a managed
  cluster (EKS, GKE), it would deploy the same objects. The images would come from a
  registry instead of being loaded into the node.
