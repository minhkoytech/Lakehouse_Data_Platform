terraform {
  # 1.11 for write-only arguments: secrets go to the cluster without entering the state.
  required_version = ">= 1.11"

  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "3.6.0"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "3.3.0"
    }
    kubectl = {
      # Server-side apply with drift detection, and kustomize built in. hashicorp/kubernetes'
      # kubernetes_manifest needs no extra provider but cannot replace a changed Job.
      source  = "alekc/kubectl"
      version = "3.0.3"
    }
    random = {
      source = "hashicorp/random"
      # 3.9 for the ephemeral random_bytes resource.
      version = "3.9.1"
    }
  }
}
