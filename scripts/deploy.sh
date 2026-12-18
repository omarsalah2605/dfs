#!/usr/bin/env bash
# Deploy everything.  Local images: ./scripts/deploy.sh
#                     From GHCR:    ./scripts/deploy.sh ghcr.io/<owner> <tag>
set -euo pipefail
cd "$(dirname "$0")/.."
registry="${1:-}" tag="${2:-}"
kubectl apply -f k8s/namespace.yaml
for file in services/*/k8s/*.yaml; do
  if [ -n "$registry" ]; then
    sed -E "s#image: dfs/([a-z]+):dev#image: $registry/dfs-\1:$tag#" "$file" | kubectl apply -f -
  else
    kubectl apply -f "$file"
  fi
done
kubectl apply -f k8s/monitoring
for s in auth metadata registry replication; do
  kubectl -n dfs rollout status "statefulset/$s-db" --timeout=300s
  kubectl -n dfs rollout status "deployment/$s" --timeout=300s
done
kubectl -n dfs rollout status statefulset/storage --timeout=300s
