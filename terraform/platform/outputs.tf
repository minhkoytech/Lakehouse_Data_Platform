output "namespace" {
  description = "Namespace of every object this configuration manages."
  value       = local.namespace
}

output "airflow_image" {
  description = "Image of every Airflow pod, tagged with the hash of the code baked in."
  value       = "lakehouse-platform/airflow-k8s:${var.airflow_image_tag}"
}

output "charts" {
  description = "Chart and app version of each Helm release."
  value = {
    for release in [helm_release.trino, helm_release.airflow] :
    release.name => "${release.metadata.chart} ${release.metadata.version} (app ${release.metadata.app_version})"
  }
}

output "urls" {
  description = "Host ports, the same as with Docker Compose (k8s/kind-cluster.yaml)."
  value = {
    airflow       = "http://localhost:8080"
    trino         = "http://localhost:8090"
    rustfs        = "http://localhost:9001"
    spark_ui      = "http://localhost:4040"
    spark_connect = "sc://localhost:15002"
  }
}
