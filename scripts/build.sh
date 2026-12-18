#!/usr/bin/env bash
# Build the five images with the local Docker and load them into Minikube.
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/sync_common.sh
for s in auth metadata storage registry replication; do
  docker build -t "dfs/$s:dev" "services/$s"
  minikube image load --overwrite=true "dfs/$s:dev"
done
