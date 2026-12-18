import hashlib
from types import SimpleNamespace

import main
import pytest
from common import AppError

HASH = hashlib.sha256(b"data").hexdigest()


@pytest.fixture
def cluster(monkeypatch):
    """storage-1 is down; chunk 1 lived on storage-0 and storage-1."""
    state = SimpleNamespace(
        nodes={"storage-0": "http://n0", "storage-2": "http://n2"},
        holders=["storage-0", "storage-1"],
        written=[],
        fail_reads=False,
    )

    def call(method, url, **_):
        if method == "GET" and state.fail_reads:
            raise AppError(500, "CHAOS_ERROR", "no")
        if method == "PUT":
            state.written.append(url)
        return SimpleNamespace(content=b"data")

    def call_json(method, url, json=None, **_):
        if url.endswith("/nodes"):
            return {"nodes": [{"id": k, "base_url": v} for k, v in state.nodes.items()]}
        if method == "PUT":
            state.holders = json["node_ids"]
        if url.endswith("/chunks"):
            return {"chunks": [{"chunk_id": 1, "hash": HASH, "nodes": state.holders}]}
        return {"chunk_id": 1, "hash": HASH, "nodes": state.holders}

    monkeypatch.setattr(main, "call", call)
    monkeypatch.setattr(main, "call_json", call_json)
    return state


def tasks(client):
    return client.get("/replication/tasks").json()["data"]["tasks"]


def test_plan_uses_distinct_nodes_and_spreads_chunks(client, cluster):
    cluster.nodes["storage-1"] = "http://n1"
    plans = [
        client.post("/replication/plan", json={"chunk_id": i, "size": 1}).json()["data"]["target_nodes"]
        for i in range(3)
    ]
    assert all(len(set(p)) == 2 for p in plans)
    assert {n for p in plans for n in p} == set(cluster.nodes)


def test_node_down_copies_the_chunk(client, cluster):
    r = client.post("/replication/node-down", json={"node_id": "storage-1"})
    assert r.json()["data"]["tasks_created"] == 1
    assert main.scan() == 0  # no duplicate while the first is active
    main.run_tasks()
    assert cluster.written == ["http://n2/objects/1"]
    assert cluster.holders == ["storage-0", "storage-2"]
    assert tasks(client)[0]["status"] == "DONE"


def test_retry_then_give_up(client, cluster):
    cluster.fail_reads = True
    main.scan()
    main.run_tasks()
    assert (tasks(client)[0]["status"], tasks(client)[0]["attempts"]) == ("PENDING", 1)
    for _ in range(main.MAX_ATTEMPTS):
        main.run_tasks()
    assert (tasks(client)[0]["status"], tasks(client)[0]["attempts"]) == ("FAILED", 5)


def test_no_plan_without_nodes(client, cluster):
    cluster.nodes = {}
    r = client.post("/replication/plan", json={"chunk_id": 1, "size": 1})
    assert r.json()["error"]["code"] == "NO_STORAGE_NODES"
