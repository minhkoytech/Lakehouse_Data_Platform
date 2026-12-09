# Everything inside the cluster: the manifests of k8s/base, the secrets they read, and the
# Trino and Airflow charts (charts.tf).

locals {
  k8s = "${path.module}/../../k8s"
  # k8s/base sets the namespace of every object it holds; the secrets and charts follow it.
  namespace = yamldecode(file("${local.k8s}/base/kustomization.yaml")).namespace
  labels    = yamldecode(file("${local.k8s}/base/kustomization.yaml")).labels[0].pairs
}

# --- k8s/base: storage, catalog, Spark Connect, Airflow's database ---------------------------
#
# Built with kustomize and applied object by object with server-side apply, so a plan names
# each object that changes, an object removed from k8s/base is deleted, and a change made by
# hand in the cluster shows up as drift (a server-side dry run, like `kubectl diff`).
#
# Terraform owns every field it sets: the apply takes back a field changed by hand
# (force_conflicts, as `kubectl apply --server-side --force-conflicts`). Without it, the
# apply stops on a conflict with the other field manager, and the drift stays.

data "kubectl_kustomize_documents" "base" {
  target = "${local.k8s}/base"
}

locals {
  # Keyed by kind and name, not by position: adding an object to k8s/base must not move the
  # others to new addresses, which would delete and recreate them.
  base = {
    for doc in data.kubectl_kustomize_documents.base.documents :
    "${yamldecode(doc).kind}/${yamldecode(doc).metadata.name}" => doc
  }
}

resource "kubectl_manifest" "namespace" {
  for_each = { for key, doc in local.base : key => doc if startswith(key, "Namespace/") }

  yaml_body         = each.value
  server_side_apply = true
  field_manager     = "terraform"
  force_conflicts   = true
  drift_engine      = "server"
}

resource "kubectl_manifest" "base" {
  for_each = { for key, doc in local.base : key => doc if !startswith(key, "Namespace/") }

  yaml_body         = each.value
  server_side_apply = true
  field_manager     = "terraform"
  force_conflicts   = true
  drift_engine      = "server"

  # Deployments and StatefulSets: wait for the rollout (the default), so the charts start
  # against a working object store and catalog. Spark Connect takes about a minute.
  # The storage-init Job: its pod template is immutable, so a changed Job is deleted and
  # created again, and the apply waits for it to create the buckets.
  force_new = startswith(each.key, "Job/")
  dynamic "wait_for" {
    for_each = startswith(each.key, "Job/") ? [1] : []
    content {
      condition {
        type   = "Complete"
        status = "True"
      }
    }
  }

  # Pods that read a missing secret do not start.
  depends_on = [kubernetes_secret_v1.this]
}

# --- Secrets ---------------------------------------------------------------------------------
#
# Values are write-only: Terraform sends them when a secret is created, or when
# secrets_revision changes, and keeps none of them in its state. The cost: Terraform cannot
# notice when a value in the cluster differs from .env.
#
# Airflow's own keys are written once and never again. A new Fernet key would make the
# connections stored in Airflow's database unreadable, so rotating it is Airflow's own
# procedure (`airflow rotate-fernet-key`), not a side effect of changing another secret; and
# when generated, a rewrite would mean a new random key.

ephemeral "random_bytes" "fernet_key" {
  length = 32
}

ephemeral "random_bytes" "api_secret_key" {
  length = 32
}

locals {
  write_once = toset(["airflow-fernet-key", "airflow-api-secret-key"])

  # Ephemeral, like the variables they come from: usable only in write-only arguments.
  secret_data = {
    "lakehouse-s3" = {
      AWS_ACCESS_KEY_ID     = var.s3_access_key
      AWS_SECRET_ACCESS_KEY = var.s3_secret_key
    }
    "airflow-db" = {
      password = var.airflow_db_password
    }
    "airflow-metadata" = {
      connection = "postgresql://airflow:${var.airflow_db_password}@airflow-db:5432/airflow"
    }
    "airflow-jwt" = {
      jwt-secret = var.airflow_jwt_secret
    }
    # Fernet keys are 32 bytes in URL-safe base64.
    "airflow-fernet-key" = {
      fernet-key = (var.airflow_fernet_key != "" ? var.airflow_fernet_key
      : replace(replace(ephemeral.random_bytes.fernet_key.base64, "+", "-"), "/", "_"))
    }
    "airflow-api-secret-key" = {
      api-secret-key = ephemeral.random_bytes.api_secret_key.base64
    }
    # Read by the chart's create-user job (k8s/helm/airflow-values.yaml), so the password
    # never becomes a Helm value.
    "airflow-admin" = {
      password = var.airflow_admin_password
    }
  }
}

resource "kubernetes_secret_v1" "this" {
  # The names are listed again because for_each cannot iterate over an ephemeral value.
  for_each = toset([
    "lakehouse-s3", "airflow-db", "airflow-metadata", "airflow-jwt", "airflow-fernet-key",
    "airflow-api-secret-key", "airflow-admin",
  ])

  metadata {
    name      = each.key
    namespace = local.namespace
    labels    = local.labels
  }

  data_wo          = local.secret_data[each.key]
  data_wo_revision = contains(local.write_once, each.key) ? 1 : var.secrets_revision

  # The namespace is in k8s/base.
  depends_on = [kubectl_manifest.namespace]
}
