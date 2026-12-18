# API

Every answer uses the standard format from the specification. The Swagger page of each running service is at `/docs`, and its schema is in `docs/openapi/`.

Access: **open** needs nothing, **user token** needs `Authorization: Bearer <token>`, **internal** needs `X-Internal-Token`.

Every service also has `GET /health`, `GET /ready` and `GET /metrics`.

## auth

| Method | Path | Access | Input |
|---|---|---|---|
| POST | `/auth/register` | open | name, email, password |
| POST | `/auth/login` | open | email, password |
| POST | `/auth/refresh` | open | refresh_token |
| GET | `/auth/verify` | user token | none |

## metadata

| Method | Path | Access | Input |
|---|---|---|---|
| POST | `/files` | user token | file (multipart) |
| GET | `/files` | user token | none |
| GET | `/files/{file_id}` | user token | none |
| DELETE | `/files/{file_id}` | user token | none |
| GET | `/files/{file_id}/download` | user token | none |
| GET | `/chunks` | internal | none |
| GET | `/chunks/{chunk_id}/replicas` | open | none |
| PUT | `/chunks/{chunk_id}/replicas` | internal | node_ids |

## storage

| Method | Path | Access | Input |
|---|---|---|---|
| PUT | `/objects/{chunk_id}` | internal | raw bytes |
| GET | `/objects/{chunk_id}` | internal | none |
| DELETE | `/objects/{chunk_id}` | internal | none |
| POST | `/chaos/latency` | internal | ms |
| POST | `/chaos/error-rate` | internal | rate |
| DELETE | `/chaos` | internal | none |

## registry

| Method | Path | Access | Input |
|---|---|---|---|
| POST | `/nodes/register` | internal | name, base_url, used_bytes |
| POST | `/nodes/{node_id}/heartbeat` | internal | used_bytes |
| GET | `/nodes` | open | none |

## replication

| Method | Path | Access | Input |
|---|---|---|---|
| POST | `/replication/plan` | internal | chunk_id, size |
| POST | `/replication/node-down` | internal | node_id |
| GET | `/replication/tasks` | open | none |
| POST | `/integrity/check` | internal | none |

## Error codes

| Code | HTTP | Meaning |
|---|---|---|
| VALIDATION_ERROR | 422 | Input missing or wrong |
| NO_TOKEN, BAD_TOKEN, BAD_CREDENTIALS, BAD_REFRESH_TOKEN | 401 | Not logged in |
| FORBIDDEN | 403 | Internal endpoint |
| FILE_NOT_FOUND, CHUNK_NOT_FOUND, NODE_NOT_FOUND | 404 | Does not exist, or belongs to someone else |
| EMAIL_TAKEN, FILE_NOT_AVAILABLE, CHUNK_CORRUPTED | 409 | Conflict with the current state |
| EMPTY_FILE | 400 | Nothing to store |
| CHAOS_ERROR, INTERNAL_ERROR | 500 | Injected or unexpected failure |
| STORAGE_UNAVAILABLE, CHUNK_UNAVAILABLE, NO_STORAGE_NODES, UPSTREAM_UNREACHABLE, NOT_READY | 503 | A dependency is down |
