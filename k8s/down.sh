#!/usr/bin/env bash
# Deletes the kind cluster and everything in it, data included (the volumes live in the
# node container). The Compose stack and its volumes are not touched.
set -euo pipefail
kind delete cluster --name lakehouse
