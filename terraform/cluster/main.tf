# The local Kubernetes cluster the platform configuration deploys to.
#
# Its shape (name, nodes, host ports) stays in k8s/kind-cluster.yaml, which
# tests/test_k8s.py checks against docker-compose.yml; this file only translates that YAML
# into the provider's schema, so the two cannot drift apart.
#
# kind cannot change a cluster in place: any change here replaces the cluster and deletes
# everything in it. k8s/up.sh stops before applying a plan that would do that.

locals {
  config = yamldecode(file("${path.module}/../../k8s/kind-cluster.yaml"))
}

resource "kind_cluster" "this" {
  name           = local.config.name
  wait_for_ready = true
  # Where the kind CLI writes it, so kubectl finds the context. Left unset, the provider also
  # copies the admin kubeconfig into the working directory, inside this repository.
  kubeconfig_path = pathexpand("~/.kube/config")

  kind_config {
    kind        = local.config.kind
    api_version = local.config.apiVersion

    dynamic "node" {
      for_each = local.config.nodes
      content {
        role = node.value.role

        dynamic "extra_port_mappings" {
          for_each = try(node.value.extraPortMappings, [])
          content {
            container_port = extra_port_mappings.value.containerPort
            host_port      = extra_port_mappings.value.hostPort
            listen_address = extra_port_mappings.value.listenAddress
          }
        }
      }
    }
  }
}
