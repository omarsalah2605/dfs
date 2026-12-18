"""End-to-end test: starts all services as real processes (3 storage nodes), then
uploads a file, kills a node, waits for re-replication and downloads the file.

Databases are temporary SQLite files. Set PG_URL (postgresql+psycopg://user:pw@host)
to use PostgreSQL databases named auth, metadata, registry and replication instead.
"""
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).parent.parent / "services"
PORTS = {"auth": 18001, "metadata": 18002, "registry": 18003, "replication": 18004}
PORTS |= {f"storage-{i}": 18010 + i for i in range(3)}
URL = {name: f"http://127.0.0.1:{port}" for name, port in PORTS.items()}
INTERNAL = {"X-Internal-Token": "test-token"}


def start(name, tmp):
    service = name.split("-")[0]
    env = {
        **os.environ,
        "SERVICE_NAME": service,
        "INTERNAL_TOKEN": "test-token",
        "AUTH_URL": URL["auth"],
        "METADATA_URL": URL["metadata"],
        "REGISTRY_URL": URL["registry"],
        "REPLICATION_URL": URL["replication"],
        "NODE_ID": name,
        "BASE_URL": URL[name],
        "DATA_DIR": f"{tmp}/{name}",
        "DATABASE_URL": f"sqlite:///{tmp}/{name}.db",
        "HEARTBEAT_SECONDS": "0.5",
        "HEARTBEAT_TIMEOUT_SECONDS": "3",
        "CHECK_INTERVAL_SECONDS": "0.5",
        "SCAN_INTERVAL_SECONDS": "2",
    }
    if os.getenv("PG_URL") and service != "storage":
        env["DATABASE_URL"] = f"{os.environ['PG_URL']}/{service}"
    command = [sys.executable, "-m", "uvicorn", "main:app", "--port", str(PORTS[name]), "--no-access-log"]
    return subprocess.Popen(command, cwd=ROOT / service, env=env, stdout=open(f"{tmp}/{name}.log", "a"))


def wait(check, seconds=30):
    deadline = time.time() + seconds
    while time.time() < deadline:
        try:
            if check():
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise AssertionError("timed out")


def get(name, path, **kwargs):
    return httpx.get(URL[name] + path, timeout=30, **kwargs)


def nodes_up():
    return {n["id"] for n in get("registry", "/nodes?status=UP").json()["data"]["nodes"]}


@pytest.fixture
def cluster(tmp_path):
    running = {name: start(name, tmp_path) for name in PORTS}
    try:
        for name in PORTS:
            wait(lambda n=name: get(n, "/ready").status_code == 200)
        wait(lambda: len(nodes_up()) == 3)
        yield running, tmp_path
    finally:
        for process in running.values():
            process.kill()
            process.wait()


def test_upload_failure_recovery_download(cluster):
    running, tmp = cluster
    email = f"e2e-{time.time()}@mail.com"
    user = {"name": "Ali", "email": email, "password": "Strong123"}
    token = httpx.post(URL["auth"] + "/auth/register", json=user).json()["data"]["token"]
    auth = {"Authorization": f"Bearer {token}"}
    assert get("metadata", "/files").status_code == 401

    # Upload: 5.5 MB becomes 6 chunks, two copies each, spread over all three nodes.
    content = os.urandom(5 * 1024 * 1024 + 512 * 1024)
    upload = {"file": ("big.bin", content)}
    reply = httpx.post(URL["metadata"] + "/files", files=upload, headers=auth, timeout=60)
    assert reply.status_code == 201, reply.text
    data = reply.json()["data"]
    assert (data["chunks"], data["replication_factor"], data["status"]) == (6, 2, "AVAILABLE")
    file_url = f"/files/{data['file_id']}"

    def placement():
        return [set(c["nodes"]) for c in get("metadata", file_url, headers=auth).json()["data"]["chunks"]]

    assert set.union(*placement()) == {"storage-0", "storage-1", "storage-2"}

    # Chaos: one node always fails, reads use the other replica.
    httpx.post(URL["storage-0"] + "/chaos/error-rate", json={"rate": 1}, headers=INTERNAL)
    assert get("metadata", file_url + "/download", headers=auth).content == content
    httpx.delete(URL["storage-0"] + "/chaos", headers=INTERNAL)

    # Failure: kill storage-1. Every chunk must get back to two live copies.
    running["storage-1"].kill()
    wait(lambda: nodes_up() == {"storage-0", "storage-2"})
    wait(lambda: all(p == {"storage-0", "storage-2"} for p in placement()))
    assert get("replication", "/replication/tasks").json()["data"]["counts"].get("DONE", 0) >= 4
    assert get("metadata", file_url + "/download", headers=auth).content == content

    # Corruption: damage one chunk on disk, the integrity check repairs it.
    damaged = next((tmp / "storage-0").glob("*.chunk"))
    good = damaged.read_bytes()
    damaged.write_bytes(b"broken")
    report = httpx.post(URL["replication"] + "/integrity/check", headers=INTERNAL, timeout=60).json()["data"]
    assert len(report["bad_replicas"]) == 1
    wait(lambda: damaged.read_bytes() == good)

    # Recovery: the node comes back and is UP again.
    running["storage-1"] = start("storage-1", tmp)
    wait(lambda: len(nodes_up()) == 3)

    assert httpx.delete(URL["metadata"] + file_url, headers=auth, timeout=30).status_code == 200
    assert get("metadata", file_url, headers=auth).status_code == 404
    assert list((tmp / "storage-0").glob("*.chunk")) == []
