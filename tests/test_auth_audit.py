from __future__ import annotations

from fastapi.testclient import TestClient

from conftest import ADMIN, AGENT, OPERATOR, VIEWER

RULE = {"name": "r1", "expression": "queue_depth > 1", "for_ms": 0, "severity": "info"}


def test_whoami_per_role(app):
    for token, role in ((ADMIN, "admin"), (OPERATOR, "operator"), (VIEWER, "viewer"), (AGENT, "agent")):
        with TestClient(app) as client:
            client.headers.update({"X-API-Token": token})
            body = client.get("/api/v1/whoami").json()
            assert body["role"] == role


def test_agent_cannot_read_overview(agent_client):
    assert agent_client.get("/api/v1/overview").status_code == 403


def test_missing_token_is_401(client):
    response = client.get("/api/v1/rules", headers={"X-API-Token": ""})
    assert response.status_code == 401
    assert "WWW-Authenticate" in response.headers


def test_audit_records_writes_only(client):
    client.post("/api/v1/rules", json=RULE)
    client.get("/api/v1/rules")
    audit = client.get("/api/v1/audit").json()["audit"]
    assert len(audit) == 1
    entry = audit[0]
    assert entry["action"] == "rule.create"
    assert entry["actor"] == "admin"
    assert entry["role"] == "admin"
    assert entry["target"].startswith("rule:")
    assert entry["detail"]["name"] == "r1"


def test_audit_covers_mutations(client, runtime, clock, app):
    rule_id = client.post("/api/v1/rules", json=RULE).json()["id"]
    client.put(f"/api/v1/rules/{rule_id}", json={"enabled": False})
    channel = client.post("/api/v1/channels", json={"name": "c", "kind": "demo"}).json()
    client.post(f"/api/v1/channels/{channel['id']}/test")
    client.delete(f"/api/v1/rules/{rule_id}")

    with TestClient(app) as op:
        op.headers.update({"X-API-Token": OPERATOR})
        now = clock.now_ms()
        op.post(
            "/api/v1/silences",
            json={
                "matchers": [{"name": "service", "value": "api"}],
                "starts_at": now,
                "ends_at": now + 1000,
            },
        )
    actions = [entry["action"] for entry in client.get("/api/v1/audit").json()["audit"]]
    assert {"rule.create", "rule.update", "rule.delete", "channel.create", "channel.test", "silence.create"} <= set(actions)
    assert any(entry["role"] == "operator" for entry in client.get("/api/v1/audit").json()["audit"])


def test_viewer_can_read_audit(viewer_client):
    assert viewer_client.get("/api/v1/audit").status_code == 200


def test_operator_cannot_use_admin_endpoints(app):
    with TestClient(app) as client:
        client.headers.update({"X-API-Token": OPERATOR})
        assert client.post("/api/v1/admin/compact").status_code == 403
        assert client.post("/api/v1/admin/bootstrap").status_code == 403


def test_admin_can_compact(client, clock, runtime):
    now = clock.now_ms()
    runtime.ingest.ingest(
        actor="t",
        payload=[{"metric": "m", "labels": {}, "value": 1, "ts": now - 1_800_000}],
        batch_id=None,
        now=now,
    )
    response = client.post("/api/v1/admin/compact")
    assert response.status_code == 200
    assert response.json()["sealed_blocks"] >= 1


def test_silence_requires_matcher(client):
    now = 1_700_000_000_000
    response = client.post(
        "/api/v1/silences", json={"matchers": [], "starts_at": now, "ends_at": now + 1000}
    )
    assert response.status_code == 422


def test_silence_rejects_inverted_window(client, clock):
    now = clock.now_ms()
    response = client.post(
        "/api/v1/silences",
        json={"matchers": [{"name": "a", "value": "b"}], "starts_at": now + 1000, "ends_at": now},
    )
    assert response.status_code == 422
    assert "ends_at" in response.json()["detail"]
