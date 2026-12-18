from datetime import timedelta

import main
from common import AppError, Session, utcnow
from sqlalchemy import update

NODE = {"name": "storage-0", "base_url": "http://storage-0"}


def make_stale():
    with Session() as db:
        db.execute(update(main.Node).values(last_seen=utcnow() - timedelta(seconds=60)))
        db.commit()


def test_silent_node_goes_down_once_and_comes_back(client, monkeypatch):
    events = []
    monkeypatch.setattr(main, "call_json", lambda *a, json, **k: events.append(json))
    client.post("/nodes/register", json=NODE)
    main.detect_failures()
    assert events == []
    make_stale()
    main.detect_failures()
    main.detect_failures()
    assert events == [{"node_id": "storage-0"}]
    assert client.get("/nodes?status=UP").json()["data"]["nodes"] == []
    client.post("/nodes/storage-0/heartbeat", json={"used_bytes": 5})
    assert client.get("/nodes?status=UP").json()["data"]["nodes"][0]["used_bytes"] == 5


def test_node_goes_down_even_if_the_event_cannot_be_sent(client, monkeypatch):
    def broken(*a, **k):
        raise AppError(503, "UPSTREAM_UNREACHABLE", "down")

    monkeypatch.setattr(main, "call_json", broken)
    client.post("/nodes/register", json=NODE)
    make_stale()
    main.detect_failures()
    assert client.get("/nodes").json()["data"]["nodes"][0]["status"] == "DOWN"


def test_heartbeat_unknown_node_and_missing_token(client):
    assert client.post("/nodes/x/heartbeat", json={}).status_code == 404
    r = client.post("/nodes/register", json=NODE, headers={"X-Internal-Token": "no"})
    assert r.status_code == 403
