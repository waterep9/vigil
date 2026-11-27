from __future__ import annotations

from vigil.api.app import create_app

from conftest import ADMIN, AGENT, make_settings


def _sample(metric="m", labels=None, value=1.0, ts=0):
    return {"metric": metric, "labels": labels or {}, "value": value, "ts": ts}


def test_agent_can_ingest_but_cannot_query(agent_client, clock):
    response = agent_client.post(
        "/api/v1/ingest", json={"samples": [_sample(ts=clock.now_ms())]}
    )
    assert response.status_code == 200
    assert agent_client.get("/api/v1/query", params={"query": "m"}).status_code == 403


def test_viewer_cannot_ingest(viewer_client, clock):
    response = viewer_client.post("/api/v1/ingest", json={"samples": [_sample(ts=clock.now_ms())]})
    assert response.status_code == 403


def test_invalid_token(client):
    response = client.get("/api/v1/overview", headers={"X-API-Token": "nope"})
    assert response.status_code == 401


def test_bearer_token_works(client):
    response = client.get(
        "/api/v1/overview", headers={"X-API-Token": "", "Authorization": f"Bearer {ADMIN}"}
    )
    assert response.status_code == 200


def test_partial_rejection_reports_index(client, clock):
    now = clock.now_ms()
    response = client.post(
        "/api/v1/ingest",
        json={
            "samples": [
                _sample("ok_metric", {"a": "1"}, 1.0, now),
                _sample("bad metric", {}, 1.0, now),
                _sample("ok_metric", {"a": "2"}, "not-a-number", now),
                _sample("ok_metric", {"a": "3"}, 1.0, now + 3_600_000),
            ]
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["accepted"] == 1
    assert body["rejected_count"] == 3
    assert [item["index"] for item in body["rejected"]] == [1, 2, 3]
    assert "超前" in body["rejected"][2]["reason"]


def test_old_sample_rejected(client, clock):
    now = clock.now_ms()
    response = client.post(
        "/api/v1/ingest",
        json={"samples": [_sample(ts=now - 3 * 86_400_000)]},
    )
    assert response.json()["rejected_count"] == 1
    assert "保留期" in response.json()["rejected"][0]["reason"]


def test_duplicate_batch_is_idempotent(client, clock):
    now = clock.now_ms()
    payload = {"batch_id": "fixed-batch", "samples": [_sample(ts=now)]}
    first = client.post("/api/v1/ingest", json=payload).json()
    second = client.post("/api/v1/ingest", json=payload).json()
    assert first["duplicate"] is False and first["accepted"] == 1
    assert second["duplicate"] is True
    assert client.get("/api/v1/overview").json()["storage"]["head_samples"] == 1


def test_batch_too_large(tmp_path, clock):
    settings = make_settings(tmp_path, db_name="big.db", max_samples_per_batch=2)
    app = create_app(settings, clock=clock)
    from fastapi.testclient import TestClient

    with TestClient(app) as client:
        client.headers.update({"X-API-Token": ADMIN})
        response = client.post(
            "/api/v1/ingest",
            json={"samples": [_sample(ts=clock.now_ms()) for _ in range(3)]},
        )
        assert response.status_code == 413
    app.state.runtime.close()


def test_rate_limit_returns_429(tmp_path, clock):
    settings = make_settings(
        tmp_path, db_name="rate.db", ingest_rate_per_sec=0.001, ingest_burst=1
    )
    app = create_app(settings, clock=clock)
    from fastapi.testclient import TestClient

    with TestClient(app) as client:
        client.headers.update({"X-API-Token": AGENT})
        first = client.post("/api/v1/ingest", json={"samples": [_sample(ts=clock.now_ms())]})
        second = client.post("/api/v1/ingest", json={"samples": [_sample(ts=clock.now_ms())]})
        assert first.status_code == 200
        assert second.status_code == 429
        assert int(second.headers["Retry-After"]) >= 1
    app.state.runtime.close()


def test_series_cardinality_cap(tmp_path, clock):
    settings = make_settings(tmp_path, db_name="cap.db", max_series=2)
    app = create_app(settings, clock=clock)
    from fastapi.testclient import TestClient

    with TestClient(app) as client:
        client.headers.update({"X-API-Token": ADMIN})
        now = clock.now_ms()
        payload = {
            "samples": [
                _sample("m", {"a": str(i)}, 1.0, now) for i in range(5)
            ]
        }
        body = client.post("/api/v1/ingest", json=payload).json()
        assert body["accepted"] == 2
        assert body["rejected_count"] == 3
        assert "上限" in body["rejected"][0]["reason"]

        # 已存在的序列仍可继续写入
        body = client.post("/api/v1/ingest", json={"samples": [_sample("m", {"a": "0"}, 2.0, now)]}).json()
        assert body["accepted"] == 1
    app.state.runtime.close()


def test_missing_samples_field(client, clock):
    response = client.post("/api/v1/ingest", json={})
    assert response.status_code == 422


def test_viewer_ingest_403_and_read_ok(viewer_client):
    assert viewer_client.get("/api/v1/rules").status_code == 200
    assert viewer_client.post("/api/v1/rules", json={"name": "x", "expression": "m"}).status_code == 403
