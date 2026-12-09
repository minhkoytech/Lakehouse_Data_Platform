#!/usr/bin/env bash
# Deletes the kind cluster and everything in it, data included (the volumes live in the
# node container). The Compose stack and its volumes are not touched.
#
# Only the cluster is destroyed through Terraform. Everything terraform/platform manages
# lived inside it, so that state is discarded rather than destroyed object by object.
set -euo pipefail

cd "$(dirname "$0")/.."
terraform -chdir=terraform/cluster init -input=false > /dev/null
terraform -chdir=terraform/cluster destroy -input=false -auto-approve
rm -f terraform/platform/terraform.tfstate terraform/platform/terraform.tfstate.backup
