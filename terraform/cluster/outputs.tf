# Read by terraform/platform through its terraform_remote_state data source.

output "name" {
  description = "Name of the kind cluster (its node container is <name>-control-plane)."
  value       = kind_cluster.this.name
}

output "context_name" {
  description = "kubectl context of the cluster, also written to the default kubeconfig."
  value       = kind_cluster.this.context_name
}

output "endpoint" {
  description = "Address of the cluster's API server."
  value       = kind_cluster.this.endpoint
}

output "cluster_ca_certificate" {
  description = "CA certificate that signs the API server's certificate."
  value       = kind_cluster.this.cluster_ca_certificate
}

output "client_certificate" {
  description = "Client certificate of the cluster admin."
  value       = kind_cluster.this.client_certificate
  sensitive   = true
}

output "client_key" {
  description = "Private key of the cluster admin."
  value       = kind_cluster.this.client_key
  sensitive   = true
}

output "kubeconfig" {
  description = "Admin kubeconfig of the cluster."
  value       = kind_cluster.this.kubeconfig
  sensitive   = true
}
