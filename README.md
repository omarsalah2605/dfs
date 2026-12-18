# Distributed File Storage

Five microservices that store files as replicated chunks and repair themselves when a storage node fails.

| Service | Job |
|---|---|
| auth | users, login, tokens |
| metadata | upload, download, where every chunk is |
| storage (3 pods) | chunk bytes, chaos endpoints |
| registry | heartbeats, finds dead nodes |
| replication | placement, re-replication, integrity check |

## Run

    pip install -r requirements-dev.txt
    bash scripts/test.sh                    # lint, unit tests, end-to-end test
    minikube start --cpus=4 --memory=6g
    bash scripts/build.sh
    bash scripts/deploy.sh
    bash scripts/smoke.sh

Roll back with `bash scripts/rollback.sh`.

## Documents

- [docs/DESIGN.md](docs/DESIGN.md): all diagrams, databases and decisions
- [docs/API.md](docs/API.md): every endpoint
- Live API pages: `/docs` on each service

The values in `secret.yaml` are for development only. Change them before any real deployment.
`services/shared` is the master copy of the common files. Edit there, then run `bash scripts/sync_common.sh`.

Author: Omar Mohamed Salah (22100826)
