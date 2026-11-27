from __future__ import annotations


def test_healthz(client):
    response = client.get("/api/v1/healthz")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert "X-Response-Time-Ms" in response.headers


def test_ingest_then_query(client, runtime, clock):
    now = clock.now_ms()
    payload = {
        "batch_id": "b-1",
        "samples": [
            {"metric": "http_requests_total", "labels": {"service": "api"}, "value": 10, "ts": now - 2000},
            {"metric": "http_requests_total", "labels": {"service": "api"}, "value": 20, "ts": now - 1000},
        ],
    }
    response = client.post("/api/v1/ingest", json=payload)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["accepted"] == 2
    assert body["series_created"] == 1

    query = client.get("/api/v1/query", params={"query": "http_requests_total"})
    assert query.status_code == 200, query.text
    series = query.json()["series"]
    assert len(series) == 1
    assert series[0]["labels"]["service"] == "api"
    assert series[0]["value"][1] == 20


def test_missing_token(client):
    response = client.get("/api/v1/overview", headers={"X-API-Token": ""})
    assert response.status_code == 401


def test_overview_shape(client):
    body = client.get("/api/v1/overview").json()
    assert body["series"] == 0
    assert body["alerts"]["firing"] == 0
    assert "storage" in body
