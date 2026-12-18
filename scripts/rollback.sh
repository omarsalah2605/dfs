#!/usr/bin/env bash
# Return every service to its previous version.
set -euo pipefail
targets="deployment/auth deployment/metadata deployment/registry deployment/replication statefulset/storage"
for t in $targets; do
  kubectl -n dfs rollout undo "$t" || echo "$t has no previous version"
done
for t in $targets; do kubectl -n dfs rollout status "$t" --timeout=180s; done
