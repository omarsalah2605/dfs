import hashlib
from types import SimpleNamespace

import main
import pytest
from common import AppError

NODES = {"storage-0": "http://n0", "storage-1": "http://n1"}


@pytest.fixture
def cluster(monkeypatch):
    """Fake neighbours: an in-memory dict stands in for the storage nodes."""
    store = {}
    state = SimpleNamespace(store=store, broken=set(), user={"user_id": 1, "role": "user"})

    def call(method, url, content=None, **_):
        base, chunk_id = url.split("/objects/")
        if base in state.broken:
            raise AppError(503, "UPSTREAM_UNREACHABLE", "down")
        if method == "PUT":
            store[base, chunk_id] = content
        if method == "DELETE":
            store.pop((base, chunk_id), None)
        return SimpleNamespace(content=store.get((base, chunk_id)))

    def call_json(method, url, **kwargs):
        if url.endswith("/auth/verify"):
            return state.user
        if url.endswith("/nodes"):
            return {"nodes": [{"id": k, "base_url": v} for k, v in NODES.items()]}
        if url.endswith("/plan"):
            return {"target_nodes": list(NODES)}
        call(method, url, **kwargs)
        return {"hash": hashlib.sha256(kwargs["content"]).hexdigest()}

    monkeypatch.setattr(main, "call", call)
    monkeypatch.setattr(main, "call_json", call_json)
    monkeypatch.setattr(main, "CHUNK_SIZE", 4)
    return state


def upload(client, data=b"0123456789"):
    return client.post("/files", files={"file": ("a.txt", data)})


def test_upload_splits_and_download_reassembles(client, cluster):
    data = upload(client).json()["data"]
    assert (data["chunks"], data["replication_factor"], data["status"]) == (3, 2, "AVAILABLE")
    assert len(cluster.store) == 6
    assert client.get("/files/1/download").content == b"0123456789"


def test_download_survives_one_dead_node(client, cluster):
    upload(client)
    cluster.broken = {"http://n0"}
    assert client.get("/files/1/download").content == b"0123456789"
    cluster.broken = set(NODES.values())
    assert client.get("/files/1/download").json()["error"]["code"] == "CHUNK_UNAVAILABLE"


def test_failed_upload_is_marked_failed(client, cluster):
    cluster.broken = set(NODES.values())
    assert upload(client).json()["error"]["code"] == "STORAGE_UNAVAILABLE"
    assert client.get("/files").json()["data"]["files"][0]["status"] == "FAILED"


def test_other_users_cannot_see_my_file(client, cluster):
    upload(client)
    cluster.user = {"user_id": 2, "role": "user"}
    assert client.get("/files/1").status_code == 404
    cluster.user = {"user_id": 3, "role": "admin"}
    assert client.get("/files/1").status_code == 200


def test_replicas_and_delete(client, cluster):
    upload(client)
    r = client.put("/chunks/1/replicas", json={"node_ids": ["storage-1", "storage-2"]})
    assert r.json()["data"]["nodes"] == ["storage-1", "storage-2"]
    found = client.get("/chunks?node_id=storage-2").json()["data"]["chunks"]
    assert [c["chunk_id"] for c in found] == [1]
    assert client.delete("/files/1").json()["data"]["deleted"]
    assert client.get("/chunks/1/replicas").status_code == 404
    assert client.post("/files", files={"file": ("a", b"")}).json()["error"]["code"] == "EMPTY_FILE"
