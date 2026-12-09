# Trino and Airflow from their official charts, with the values files in k8s/helm. The chart
# archives are downloaded and checked against pinned checksums by k8s/up.sh.

resource "helm_release" "trino" {
  name      = "trino"
  namespace = local.namespace
  chart     = var.trino_chart
  values    = [file("${local.k8s}/helm/trino-values.yaml")]

  wait    = true
  timeout = 600

  # The `lake` catalog needs the Iceberg REST catalog and the object store.
  depends_on = [kubectl_manifest.base]
}

resource "helm_release" "airflow" {
  name      = "airflow"
  namespace = local.namespace
  chart     = var.airflow_chart
  values    = [file("${local.k8s}/helm/airflow-values.yaml")]

  # No secret here: the password is in the airflow-admin secret (main.tf).
  set = [
    { name = "images.airflow.tag", value = var.airflow_image_tag, type = "string" },
    { name = "createUserJob.defaultUser.username", value = var.airflow_admin_user, type = "string" },
  ]

  # No waiting for the pods: the chart migrates the database in a post-install hook, which
  # Helm runs after the wait, and the Airflow pods wait for that migration, so the wait would
  # never end. k8s/up.sh waits for the rollouts after the apply.
  wait    = false
  timeout = 900

  # Airflow's database, the secrets, the s3-client config map and the buckets. After Trino:
  # on a fresh node, starting both charts and the database migration at once made the
  # scheduler and the API server miss their startup probes and restart once.
  depends_on = [kubectl_manifest.base, helm_release.trino]
}
