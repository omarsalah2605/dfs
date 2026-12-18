# Design

GitHub draws the diagrams below automatically.

## 1. Architecture diagram (event driven)

Solid lines are requests. Dotted lines are events, delivered as REST callbacks because the rules allow only REST.

```mermaid
flowchart LR
  U([User]) -->|register, login| A[Auth Service]
  U -->|upload, download| M[Metadata Service]
  M -->|verify token| A
  M -->|where does the chunk go?| R[Replication Service]
  M -->|which nodes are UP?| N[Node Registry]
  M -->|chunk bytes| S[(Storage Nodes x3)]
  S -.->|event: registered, heartbeat every 5 s| N
  N -.->|event: node-down| R
  R -->|read and copy chunks| S
  R -->|find chunks, update locations| M
  R -->|which nodes are UP?| N
  P[Prometheus] -->|GET /metrics| A & M & S & N & R
  G[Grafana] --> P
```

Real systems that use the same patterns:

| Pattern here | HDFS / Google File System | Ceph | Amazon S3 |
|---|---|---|---|
| Metadata separate from data | NameNode / master | Monitors keep the cluster map | Object index separate from storage |
| Fixed-size chunks | 128 MB blocks / 64 MB chunks | Objects of 4 MB by default | Multipart upload parts |
| Heartbeats find dead nodes | DataNode to NameNode | OSDs check each other | Internal to AWS |
| Automatic re-replication | Under-replicated block queue | Recovery and backfill | Repairs lost redundancy |

One difference: GFS and HDFS clients exchange chunk bytes directly with the storage servers. Here the bytes pass through the Metadata Service, which is simpler but makes it the bottleneck.

## 2. Collaboration diagram: upload with replication

```mermaid
flowchart TB
  U([User]) -->|"1: POST /files"| M[Metadata]
  M -->|"2: GET /auth/verify"| A[Auth]
  M -->|"3: POST /replication/plan (each chunk)"| R[Replication]
  R -->|"4: GET /nodes?status=UP"| N[Registry]
  M -->|"5: GET /nodes?status=UP"| N
  M -->|"6a: PUT /objects/21"| S0[storage-0]
  M -->|"6b: PUT /objects/21"| S2[storage-2]
  M -->|"7: save locations"| D[(metadata DB)]
  M -->|"8: file_id, chunks, status"| U
```

## 3. Deployment diagram

```mermaid
flowchart TB
  subgraph K[Minikube, namespace dfs]
    subgraph DEP[Deployments, 2 pods each]
      A[auth x2]
      M[metadata x2]
      N[registry x2]
      R[replication x2]
    end
    subgraph STS[StatefulSet storage, headless Service]
      S0[storage-0] --- V0[(PVC data-storage-0)]
      S1[storage-1] --- V1[(PVC data-storage-1)]
      S2[storage-2] --- V2[(PVC data-storage-2)]
    end
    subgraph DBS[PostgreSQL StatefulSets, 1 pod and 1 PVC each]
      AD[(auth-db)]
      MD[(metadata-db)]
      ND[(registry-db)]
      RD[(replication-db)]
    end
    subgraph MON[Monitoring]
      P[Prometheus] --> G[Grafana]
    end
    A --> AD
    M --> MD
    N --> ND
    R --> RD
    M --> STS
    R --> STS
    P -.->|scrapes every pod| DEP
    P -.->|scrapes every pod| STS
  end
```

## 4. Auth Service

Lifecycle: a user is created at registration. A refresh token is created at each login, deleted when used, and refused after 7 days. Only hashes of passwords and refresh tokens are stored.

```mermaid
erDiagram
  users ||--o{ refresh_tokens : has
  users {
    int id PK
    string name
    string email UK
    string password_hash
    string role "user or admin"
    datetime created_at
  }
  refresh_tokens {
    int id PK
    int user_id FK "indexed"
    string token_hash UK
    datetime expires_at
  }
```

```mermaid
sequenceDiagram
  actor U as User
  participant A as Auth
  participant D as auth DB
  participant M as Metadata
  U->>A: POST /auth/login (email, password)
  A->>D: find user by email
  A->>A: compare scrypt hash
  A->>D: save hash of refresh token
  A-->>U: token, refresh_token
  U->>M: GET /files (Bearer token)
  M->>A: GET /auth/verify
  A->>A: check signature and expiry
  A-->>M: user_id, role
  M-->>U: list of files
```

## 5. Metadata Service

Lifecycle: a file goes UPLOADING, then AVAILABLE or FAILED. Chunks and locations are created during upload. Locations change after a repair. All rows are removed when the file is deleted.

```mermaid
erDiagram
  files ||--o{ chunks : "split into"
  chunks ||--o{ chunk_locations : "stored on"
  files {
    int id PK
    int owner_id "indexed"
    string filename
    bigint size
    string status
    datetime created_at
  }
  chunks {
    int id PK
    int file_id FK "unique with chunk_no"
    int chunk_no
    string hash "SHA-256"
    int size
  }
  chunk_locations {
    int id PK
    int chunk_id FK "unique with node_id"
    string node_id "indexed"
  }
```

```mermaid
sequenceDiagram
  actor U as User
  participant M as Metadata
  participant A as Auth
  participant R as Replication
  participant S as Storage nodes
  U->>M: POST /files
  M->>A: GET /auth/verify
  A-->>M: user_id
  loop every 1 MB chunk
    M->>M: SHA-256 of the chunk
    M->>R: POST /replication/plan
    R-->>M: storage-0, storage-2
    M->>S: PUT /objects/{chunk_id} on both nodes
    S-->>M: hash, compared with ours
    M->>M: save locations
  end
  M-->>U: file_id, chunks, AVAILABLE
  U->>M: GET /files/{id}/download
  loop every chunk
    M->>S: GET /objects/{chunk_id}, next replica if it fails
    S-->>M: bytes, hash checked
  end
  M-->>U: the whole file
```

## 6. Storage Node Service

Lifecycle: an object exists from its first write until its file is deleted. Chaos rules live until DELETE /chaos. Each node has its own SQLite file on its own volume.

```mermaid
erDiagram
  objects {
    int chunk_id PK
    string path
    int size
    string hash
  }
  chaos_rules {
    int id PK
    string type UK "latency or error_rate"
    float value
    bool enabled
  }
```

```mermaid
sequenceDiagram
  participant S as Storage node
  participant N as Node Registry
  participant M as Metadata
  S->>N: POST /nodes/register (name, base_url)
  loop every 5 s
    S->>N: POST /nodes/storage-0/heartbeat (used_bytes)
  end
  M->>S: PUT /objects/21
  S->>S: apply chaos rules
  S->>S: write temporary file, then rename
  S->>S: save path, size and hash in SQLite
  S-->>M: hash
```

## 7. Node Registry Service

Lifecycle: a row is created at the first registration and kept. Its status moves between UP and DOWN.

```mermaid
erDiagram
  nodes {
    string id PK "storage-0"
    string name
    string base_url
    datetime last_seen
    string status "UP or DOWN, indexed"
    bigint used_bytes
  }
```

```mermaid
sequenceDiagram
  participant S as storage-2
  participant N as Node Registry
  participant D as registry DB
  participant R as Replication
  S->>N: heartbeat
  N->>D: last_seen = now, status = UP
  Note over S: the pod stops
  loop every 3 s
    N->>D: UP nodes silent for more than 15 s?
  end
  N->>D: UPDATE status = DOWN only if still UP
  N->>R: POST /replication/node-down
```

## 8. Replication Service

Lifecycle: a task goes PENDING, RUNNING, then DONE or FAILED after 5 attempts. Tasks are kept as history. A partial unique index allows one active task per chunk.

```mermaid
erDiagram
  replication_policies {
    int id PK
    int default_factor
  }
  replication_tasks {
    int id PK
    int chunk_id "unique while active"
    string source_node
    string target_node
    string status "indexed"
    int attempts
    datetime created_at
    datetime updated_at
  }
```

```mermaid
sequenceDiagram
  participant N as Node Registry
  participant R as Replication
  participant M as Metadata
  participant S as Surviving node
  participant T as Healthy node
  N->>R: POST /replication/node-down (storage-2)
  R->>M: GET /chunks?node_id=storage-2
  M-->>R: affected chunks
  R->>R: create one PENDING task per chunk
  loop every task, up to 5 attempts
    R->>S: GET /objects/{chunk_id}
    S-->>R: bytes, hash checked
    R->>T: PUT /objects/{chunk_id}
    R->>M: PUT /chunks/{chunk_id}/replicas
    R->>R: mark DONE
  end
```

## 9. Decisions and known limits

- **Placement:** sort the UP nodes and start at `chunk_id % number_of_nodes`. Chunks spread evenly without any shared state.
- **Lost events:** if node-down cannot be delivered, the Replication Service still finds the problem in its scan every 15 s.
- **Two replicas of each service:** database updates with conditions make sure only one replica handles a failure or a task.
- **Internal endpoints** need the `X-Internal-Token` header, taken from a Secret.
- **Limit:** each metadata, registry and replication database is one pod. If it is down, that service is down.
- **Limit:** a node that comes back may still hold chunks that were copied elsewhere. They waste space but are never read.
