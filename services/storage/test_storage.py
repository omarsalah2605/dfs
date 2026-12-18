import main


def test_put_get_delete(client):
    assert client.put("/objects/1", content=b"hello").json()["data"]["size"] == 5
    assert client.get("/objects/1").content == b"hello"
    assert main.used_bytes() == 5
    client.delete("/objects/1")
    assert client.get("/objects/1").json()["error"]["code"] == "CHUNK_NOT_FOUND"


def test_corruption_is_detected(client):
    client.put("/objects/2", content=b"good")
    (main.DATA_DIR / "2.chunk").write_bytes(b"evil")
    assert client.get("/objects/2").json()["error"]["code"] == "CHUNK_CORRUPTED"


def test_chaos(client):
    client.put("/objects/3", content=b"x")
    client.post("/chaos/error-rate", json={"rate": 1})
    assert client.get("/objects/3").json()["error"]["code"] == "CHAOS_ERROR"
    assert client.get("/health").status_code == 200
    client.delete("/chaos")
    client.post("/chaos/latency", json={"ms": 200})
    assert client.get("/objects/3").elapsed.total_seconds() >= 0.2
    client.delete("/chaos")
    assert client.get("/objects/3").status_code == 200
