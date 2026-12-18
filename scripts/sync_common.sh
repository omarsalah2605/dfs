#!/usr/bin/env bash
# Give every service its own copy of the shared plumbing, Dockerfile and requirements.
set -euo pipefail
cd "$(dirname "$0")/.."
for s in auth metadata storage registry replication; do
  cp services/shared/{common.py,conftest.py,Dockerfile,requirements.txt} "services/$s/"
done
