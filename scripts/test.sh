#!/usr/bin/env bash
# Lint, unit tests of every service, then the end-to-end test.
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/sync_common.sh
ruff check .
for s in auth metadata storage registry replication; do (cd "services/$s" && python3 -m pytest -q); done
python3 -m pytest -q tests
