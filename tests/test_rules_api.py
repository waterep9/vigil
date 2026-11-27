from __future__ import annotations

from conftest import OPERATOR

from fastapi.testclient import TestClient

RULE = {
    "name": "queue-backlog",
    "expression": "max(queue_depth) by (service) > 100",
    "for_ms": 0,
    "severity": "warning",
    "group": "capacity",
    "summary": "队列积压",
}


def test_create_and_list_rules(client):
    created = client.post("/api/v1/rules", json=RULE)
    assert created.status_code == 201, created.text
    rule = created.json()
    assert rule["version"] == 1
    assert rule["enabled"] is True

    listing = client.get("/api/v1/rules").json()
    assert listing["count"] == 1
    assert listing["rules"][0]["name"] == "queue-backlog"


def test_invalid_expression_rejected(client):
    response = client.post("/api/v1/rules", json={**RULE, "expression": "sum by ("})
    assert response.status_code == 422
    assert "表达式非法" in response.json()["detail"]


def test_duplicate_name_conflict(client):
    client.post("/api/v1/rules", json=RULE)
    response = client.post("/api/v1/rules", json=RULE)
    assert response.status_code == 409


def test_invalid_severity(client):
    response = client.post("/api/v1/rules", json={**RULE, "severity": "urgent"})
    assert response.status_code == 422


def test_update_bumps_version(client):
    rule_id = client.post("/api/v1/rules", json=RULE).json()["id"]
    updated = client.put(
        f"/api/v1/rules/{rule_id}", json={"expression": "max(queue_depth) by (service) > 200"}
    )
    assert updated.status_code == 200
    assert updated.json()["version"] == 2
    assert "200" in updated.json()["expression"]


def test_update_missing_rule(client):
    assert client.put("/api/v1/rules/999", json={"enabled": False}).status_code == 404


def test_delete_rule(client):
    rule_id = client.post("/api/v1/rules", json=RULE).json()["id"]
    assert client.delete(f"/api/v1/rules/{rule_id}").status_code == 200
    assert client.get(f"/api/v1/rules/{rule_id}").status_code == 404


def test_viewer_cannot_create_rule(viewer_client):
    assert viewer_client.post("/api/v1/rules", json=RULE).status_code == 403


def test_operator_can_create_rule(app):
    with TestClient(app) as client:
        client.headers.update({"X-API-Token": OPERATOR})
        assert client.post("/api/v1/rules", json=RULE).status_code == 201


def test_preview_and_dryrun(client, runtime, clock):
    now = clock.now_ms()
    runtime.ingest.ingest(
        actor="t",
        payload=[{"metric": "queue_depth", "labels": {"service": "checkout"}, "value": 150, "ts": now}],
        batch_id=None,
        now=now,
    )
    preview = client.post("/api/v1/rules/preview", json={"expression": RULE["expression"]})
    assert preview.status_code == 200
    assert preview.json()["hits"] == 1

    rule_id = client.post("/api/v1/rules", json=RULE).json()["id"]
    dry = client.post(f"/api/v1/rules/{rule_id}/dryrun").json()
    assert dry["would_fire"] == 1
    assert dry["series"][0]["labels"]["service"] == "checkout"


def test_validate_endpoint(client):
    ok = client.post("/api/v1/query/validate", json={"expression": "sum(up) by (job)"}).json()
    assert ok["valid"] is True
    bad = client.post("/api/v1/query/validate", json={"expression": "sum("}).json()
    assert bad["valid"] is False
    assert bad["error"]


def test_rule_alerts_endpoint(client, runtime, clock):
    rule_id = client.post("/api/v1/rules", json=RULE).json()["id"]
    now = clock.now_ms()
    runtime.ingest.ingest(
        actor="t",
        payload=[{"metric": "queue_depth", "labels": {"service": "api"}, "value": 500, "ts": now}],
        batch_id=None,
        now=now,
    )
    runtime.tick_evaluate(now)
    body = client.get(f"/api/v1/rules/{rule_id}/alerts").json()
    assert body["count"] == 1
    assert body["alerts"][0]["state"] == "firing"


def test_disabled_rule_not_evaluated(client, runtime, clock):
    rule_id = client.post("/api/v1/rules", json={**RULE, "enabled": False}).json()["id"]
    now = clock.now_ms()
    runtime.ingest.ingest(
        actor="t",
        payload=[{"metric": "queue_depth", "labels": {"service": "api"}, "value": 500, "ts": now}],
        batch_id=None,
        now=now,
    )
    runtime.tick_evaluate(now)
    assert client.get(f"/api/v1/rules/{rule_id}/alerts").json()["count"] == 0
