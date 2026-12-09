terraform {
  # 1.11 for write-only arguments, used by the platform configuration; kept equal here.
  required_version = ">= 1.11"

  required_providers {
    kind = {
      source = "tehcyx/kind"
      # Built on kind v0.33.0, the same version the CI job installs, so both create the same
      # node image (Kubernetes 1.37).
      version = "0.13.0"
    }
  }
}
