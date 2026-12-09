# Unit tests: `terraform test` from terraform/cluster. The kind provider is mocked, so no
# cluster is created; a plan only evaluates how k8s/kind-cluster.yaml is translated.

mock_provider "kind" {}

run "cluster_follows_the_yaml" {
  command = plan

  assert {
    condition     = kind_cluster.this.name == "lakehouse"
    error_message = "The cluster name must come from k8s/kind-cluster.yaml."
  }

  assert {
    condition     = length(kind_cluster.this.kind_config[0].node) == 1
    error_message = "Expected the single control-plane node of k8s/kind-cluster.yaml."
  }

  assert {
    condition = (
      length(kind_cluster.this.kind_config[0].node[0].extra_port_mappings)
      == length(yamldecode(file("../../k8s/kind-cluster.yaml")).nodes[0].extraPortMappings)
    )
    error_message = "Every port mapping in k8s/kind-cluster.yaml must reach the cluster."
  }

  assert {
    condition = contains(
      [for m in kind_cluster.this.kind_config[0].node[0].extra_port_mappings : m.host_port], 8080
    )
    error_message = "Airflow must be on host port 8080, as with Compose."
  }
}

run "credentials_stay_out_of_the_repository" {
  command = plan

  # Left unset, the provider writes a copy of the admin kubeconfig to ./lakehouse-config.
  assert {
    condition     = kind_cluster.this.kubeconfig_path == pathexpand("~/.kube/config")
    error_message = "The kubeconfig belongs in ~/.kube/config, not in the working directory."
  }
}

run "ports_stay_on_localhost" {
  command = plan

  # Without listen_address, kind binds 0.0.0.0, and the object store, Trino and the Spark
  # Connect server (none of which asks for a password here) would be open to the network.
  assert {
    condition = alltrue([
      for m in kind_cluster.this.kind_config[0].node[0].extra_port_mappings :
      m.listen_address == "127.0.0.1"
    ])
    error_message = "Every host port must listen on 127.0.0.1 only."
  }
}
