# Unit tests: `terraform test` from terraform/platform. Every provider is mocked, so no
# cluster is needed; a plan evaluates the configuration against made-up provider data.

mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}
mock_provider "kubectl" {
  # Three objects of k8s/base: the namespace, a Service and the bucket Job.
  override_data {
    target = data.kubectl_kustomize_documents.base
    values = {
      documents = [
        "{\"apiVersion\":\"v1\",\"kind\":\"Namespace\",\"metadata\":{\"name\":\"lakehouse\"}}",
        "{\"apiVersion\":\"v1\",\"kind\":\"Service\",\"metadata\":{\"name\":\"object-store\",\"namespace\":\"lakehouse\"}}",
        "{\"apiVersion\":\"batch/v1\",\"kind\":\"Job\",\"metadata\":{\"name\":\"storage-init\",\"namespace\":\"lakehouse\"}}",
      ]
    }
  }
}

override_data {
  target = data.terraform_remote_state.cluster
  values = {
    outputs = {
      endpoint               = "https://127.0.0.1:6443"
      cluster_ca_certificate = "test-ca"
      client_certificate     = "test-certificate"
      client_key             = "test-key"
      kubeconfig             = "test-kubeconfig"
    }
  }
}

variables {
  s3_access_key          = "test-access-key"
  s3_secret_key          = "test-secret-key"
  airflow_db_password    = "test-db-password"
  airflow_jwt_secret     = "test-jwt-secret"
  airflow_admin_password = "test-admin-password"
  airflow_image_tag      = "0123456789ab"
  # Any file that exists: with the helm provider mocked, the chart is never read.
  airflow_chart = "main.tf"
  trino_chart   = "main.tf"
}

run "k8s_base_is_applied_object_by_object" {
  command = plan

  # Addresses by kind and name: a new object in k8s/base does not move the others.
  assert {
    condition = (
      keys(kubectl_manifest.namespace) == ["Namespace/lakehouse"]
      && keys(kubectl_manifest.base) == ["Job/storage-init", "Service/object-store"]
    )
    error_message = "Each object of k8s/base must have an address made of its kind and name."
  }

  # Only the Job is replaced when it changes (its pod template is immutable); replacing a
  # StatefulSet or a Service on every change would restart it for nothing.
  assert {
    condition = (
      kubectl_manifest.base["Job/storage-init"].force_new
      && !kubectl_manifest.base["Service/object-store"].force_new
    )
    error_message = "force_new is for the Job only."
  }

  assert {
    condition = alltrue([
      for m in values(merge(kubectl_manifest.namespace, kubectl_manifest.base)) :
      m.server_side_apply && m.drift_engine == "server" && m.force_conflicts
    ])
    error_message = "Every object goes through server-side apply, drift is checked by a dry run, and the apply takes back fields changed by hand."
  }
}

run "everything_in_the_namespace_of_k8s_base" {
  command = plan

  assert {
    condition     = output.namespace == "lakehouse"
    error_message = "The namespace must come from k8s/base/kustomization.yaml."
  }

  assert {
    condition = alltrue(concat(
      [for s in kubernetes_secret_v1.this : s.metadata[0].namespace == "lakehouse"],
      [helm_release.trino.namespace == "lakehouse", helm_release.airflow.namespace == "lakehouse"],
    ))
    error_message = "Secrets and charts must go to the namespace of k8s/base."
  }
}

run "secrets_are_write_only" {
  command = plan

  assert {
    condition     = length(kubernetes_secret_v1.this) == 7
    error_message = "Expected the seven secrets the manifests and charts read."
  }

  # The values themselves cannot be checked here: write-only arguments are null in every
  # plan and state, which is the point. tests/test_terraform.py checks that main.tf never
  # sets `data`.
  assert {
    condition     = alltrue([for s in kubernetes_secret_v1.this : s.data_wo_revision == 1])
    error_message = "Secret values are written at revision 1 by default."
  }

  # The admin password reaches the create-user job through the airflow-admin secret.
  assert {
    condition = alltrue([
      for s in helm_release.airflow.set : !strcontains(lower(s.name), "password")
    ])
    error_message = "No password may be passed as a Helm value: it would be stored in the state."
  }
}

run "a_new_revision_leaves_airflows_keys_alone" {
  command = plan
  variables {
    secrets_revision = 2
  }

  # Rewriting the generated Fernet key would replace it with a new random one, and the
  # connections stored in Airflow's database would no longer decrypt.
  assert {
    condition = (
      kubernetes_secret_v1.this["airflow-fernet-key"].data_wo_revision == 1
      && kubernetes_secret_v1.this["airflow-api-secret-key"].data_wo_revision == 1
      && kubernetes_secret_v1.this["airflow-db"].data_wo_revision == 2
    )
    error_message = "Only the secrets from .env may be rewritten by a new revision."
  }
}

run "airflow_runs_the_given_image" {
  command = plan

  assert {
    condition = contains(
      [for s in helm_release.airflow.set : s.value if s.name == "images.airflow.tag"], "0123456789ab"
    )
    error_message = "The Airflow pods must run the image built from this tree."
  }

  # The chart's post-install migration hook would never run while Helm waits for the pods.
  assert {
    condition     = helm_release.airflow.wait == false && helm_release.trino.wait == true
    error_message = "Helm must not wait for Airflow's pods; it may wait for Trino's."
  }
}

run "rejects_an_image_tag_that_is_not_a_code_hash" {
  command = plan
  variables {
    airflow_image_tag = "latest"
  }
  expect_failures = [var.airflow_image_tag]
}

run "rejects_secrets_revision_zero" {
  command = plan
  variables {
    secrets_revision = 0
  }
  expect_failures = [var.secrets_revision]
}
