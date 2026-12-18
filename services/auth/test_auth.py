ALI = {"name": "Ali", "email": "a@mail.com", "password": "Strong123"}


def test_register_login_verify(client):
    r = client.post("/auth/register", json=ALI)
    assert r.status_code == 201
    assert set(r.json()) == {"success", "data", "meta"}
    token = client.post("/auth/login", json=ALI).json()["data"]["token"]
    r = client.get("/auth/verify", headers={"Authorization": f"Bearer {token}"})
    assert r.json()["data"] == {"user_id": 1, "role": "user"}


def test_errors_use_the_standard_format(client):
    client.post("/auth/register", json=ALI)
    r = client.post("/auth/register", json=ALI)
    assert (r.status_code, r.json()["error"]["code"]) == (409, "EMAIL_TAKEN")
    r = client.post("/auth/login", json={**ALI, "password": "wrong"})
    assert (r.status_code, r.json()["success"]) == (401, False)
    assert client.get("/auth/verify").json()["error"]["code"] == "NO_TOKEN"
    assert client.post("/auth/register", json={}).json()["error"]["code"] == "VALIDATION_ERROR"


def test_refresh_token_works_once(client):
    body = client.post("/auth/register", json=ALI).json()["data"]
    refresh = {"refresh_token": body["refresh_token"]}
    assert client.post("/auth/refresh", json=refresh).status_code == 200
    assert client.post("/auth/refresh", json=refresh).status_code == 401


def test_health_ready_metrics(client):
    assert client.get("/health").json()["data"]["status"] == "UP"
    assert client.get("/ready").json()["data"]["status"] == "READY"
    assert "http_requests_total" in client.get("/metrics").text
