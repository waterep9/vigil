from __future__ import annotations

from conftest import push

RULE = {
    "name": "queue-backlog",
    "expression": "max(queue_depth) by (service) > 5",
    "for_ms": 60_000,
    "severity": "warning",
    "group": "capacity",
    "summary": "队列积压",
}


def make_rule(client, **overrides):
    payload = {**RULE, **overrides}
    response = client.post("/api/v1/rules", json=payload)
    assert response.status_code == 201, response.text
    return response.json()


def make_channel(client, name="demo-local", kind="demo", max_attempts=3):
    response = client.post(
        "/api/v1/channels",
        json={"name": name, "kind": kind, "url": "http://127.0.0.1:9/hook", "max_attempts": max_attempts},
    )
    assert response.status_code == 201, response.text
    return response.json()


def gauge(runtime, clock, value, service="api"):
    now = clock.now_ms()
    push(runtime, [{"metric": "queue_depth", "labels": {"service": service}, "value": value, "ts": now}], now=now)


def test_pending_then_firing_then_resolved(client, runtime, clock):
    rule = make_rule(client)
    make_channel(client)
    t0 = clock.now_ms()

    gauge(runtime, clock, 10)
    runtime.tick_evaluate(t0)
    alerts = runtime.alerts.list(rule_id=rule["id"])
    assert len(alerts) == 1
    assert alerts[0].state == "pending"
    assert alerts[0].fired_at is None
    # pending 阶段不发通知
    assert runtime.notify.stats()["queued"] == 0

    clock.advance(30_000)
    runtime.tick_evaluate()
    assert runtime.alerts.list(rule_id=rule["id"])[0].state == "pending"

    clock.advance(30_000)
    runtime.tick_evaluate()
    firing = runtime.alerts.list(rule_id=rule["id"])[0]
    assert firing.state == "firing"
    assert firing.fired_at == clock.now_ms()
    assert runtime.notify.stats()["queued"] == 1

    events = [e["type"] for e in runtime.alerts.events(firing.id)]
    assert events == ["pending", "firing"]

    # 恢复
    clock.advance(10_000)
    gauge(runtime, clock, 0)
    runtime.tick_evaluate()
    resolved = runtime.alerts.list(rule_id=rule["id"])[0]
    assert resolved.state == "resolved"
    assert resolved.resolved_at == clock.now_ms()
    assert runtime.notify.stats()["queued"] == 2
    assert [e["type"] for e in runtime.alerts.events(resolved.id)] == [
        "pending",
        "firing",
        "resolved",
    ]


def test_zero_for_fires_immediately(client, runtime, clock):
    rule = make_rule(client, for_ms=0)
    gauge(runtime, clock, 10)
    runtime.tick_evaluate(clock.now_ms())
    alert = runtime.alerts.list(rule_id=rule["id"])[0]
    assert alert.state == "firing"
    assert alert.active_at == alert.fired_at


def test_pending_recovery_does_not_notify(client, runtime, clock):
    rule = make_rule(client)
    gauge(runtime, clock, 10)
    runtime.tick_evaluate(clock.now_ms())
    clock.advance(10_000)
    gauge(runtime, clock, 0)
    runtime.tick_evaluate()
    alert = runtime.alerts.list(rule_id=rule["id"])[0]
    assert alert.state == "resolved"
    assert runtime.notify.stats()["queued"] == 0


def test_rearm_after_resolve_reuses_alert(client, runtime, clock):
    rule = make_rule(client)
    gauge(runtime, clock, 10)
    runtime.tick_evaluate(clock.now_ms())
    first_id = runtime.alerts.list(rule_id=rule["id"])[0].id
    clock.advance(70_000)
    runtime.tick_evaluate()
    assert runtime.alerts.list(rule_id=rule["id"])[0].state == "firing"

    clock.advance(10_000)
    gauge(runtime, clock, 0)
    runtime.tick_evaluate()
    assert runtime.alerts.list(rule_id=rule["id"])[0].state == "resolved"

    clock.advance(10_000)
    gauge(runtime, clock, 12)
    runtime.tick_evaluate()
    alert = runtime.alerts.list(rule_id=rule["id"])[0]
    assert alert.id == first_id
    assert alert.state == "pending"
    assert alert.fired_at is None
    assert [e["type"] for e in runtime.alerts.events(first_id)] == [
        "pending", "firing", "resolved", "pending",
    ]


def test_multiple_series_create_distinct_alerts(client, runtime, clock):
    rule = make_rule(client, for_ms=0)
    now = clock.now_ms()
    push(
        runtime,
        [
            {"metric": "queue_depth", "labels": {"service": "api"}, "value": 10, "ts": now},
            {"metric": "queue_depth", "labels": {"service": "web"}, "value": 20, "ts": now},
            {"metric": "queue_depth", "labels": {"service": "idle"}, "value": 1, "ts": now},
        ],
        now=now,
    )
    runtime.tick_evaluate(now)
    alerts = runtime.alerts.list(rule_id=rule["id"])
    assert len(alerts) == 2
    assert len({a.fingerprint for a in alerts}) == 2
    assert {dict(a.labels)["service"] for a in alerts} == {"api", "web"}


def test_silence_suppresses_notification(client, runtime, clock):
    rule = make_rule(client, for_ms=0)
    make_channel(client)
    now = clock.now_ms()
    silence = client.post(
        "/api/v1/silences",
        json={
            "matchers": [{"name": "service", "op": "=", "value": "api"}],
            "starts_at": now - 1_000,
            "ends_at": now + 3_600_000,
            "comment": "发布窗口",
        },
    )
    assert silence.status_code == 201, silence.text

    gauge(runtime, clock, 10)
    runtime.tick_evaluate()
    alert = runtime.alerts.list(rule_id=rule["id"])[0]
    assert alert.state == "firing", "静默不改变告警状态"
    assert runtime.notify.stats()["suppressed"] == 1
    assert runtime.notify.stats()["queued"] == 0

    runtime.tick_dispatch()
    assert runtime.notify.demo_deliveries() == []


def test_silence_only_matches_its_labels(client, runtime, clock):
    make_rule(client, for_ms=0)
    make_channel(client)
    now = clock.now_ms()
    client.post(
        "/api/v1/silences",
        json={
            "matchers": [{"name": "service", "op": "=", "value": "other"}],
            "starts_at": now - 1_000,
            "ends_at": now + 60_000,
            "comment": "无关静默",
        },
    )
    gauge(runtime, clock, 10)
    runtime.tick_evaluate()
    assert runtime.notify.stats()["queued"] == 1


def test_notification_dedup_on_repeated_eval(client, runtime, clock):
    make_rule(client, for_ms=0)
    make_channel(client)
    gauge(runtime, clock, 10)
    runtime.tick_evaluate()
    clock.advance(10_000)
    gauge(runtime, clock, 11)
    runtime.tick_evaluate()
    runtime.tick_evaluate()
    assert runtime.notify.stats()["queued"] == 1


def test_no_channel_no_notification(client, runtime, clock):
    rule = make_rule(client, for_ms=0)
    gauge(runtime, clock, 10)
    runtime.tick_evaluate()
    assert runtime.alerts.list(rule_id=rule["id"])[0].state == "firing"
    assert runtime.notify.stats()["queued"] == 0


def test_bad_rule_does_not_break_others(client, runtime, clock):
    broken = runtime.rules_store.create(
        name="broken",
        expression="sum(",
        for_ms=0,
        severity="warning",
        group_name="x",
        summary="",
        description="",
        enabled=True,
        now=clock.now_ms(),
    )
    good = make_rule(client, for_ms=0)
    gauge(runtime, clock, 10)
    outcomes = runtime.tick_evaluate()
    by_rule = {item["rule_id"]: item for item in outcomes}
    assert by_rule[broken.id]["error"]
    assert by_rule[good["id"]]["transitions"]
    assert runtime.rules_store.get(broken.id).last_error
    assert runtime.alerts.list(rule_id=good["id"])[0].state == "firing"


def test_ack_records_actor(client, runtime, clock):
    rule = make_rule(client, for_ms=0)
    gauge(runtime, clock, 10)
    runtime.tick_evaluate()
    alert = runtime.alerts.list(rule_id=rule["id"])[0]
    response = client.post(f"/api/v1/alerts/{alert.id}/ack")
    assert response.status_code == 200
    assert response.json()["ack_by"] == "admin"
    assert response.json()["state"] == "firing"
    assert [e["type"] for e in runtime.alerts.events(alert.id)][-1] == "ack"


def test_alert_detail_endpoint(client, runtime, clock):
    rule = make_rule(client, for_ms=0)
    gauge(runtime, clock, 10)
    runtime.tick_evaluate()
    alert_id = runtime.alerts.list(rule_id=rule["id"])[0].id
    body = client.get(f"/api/v1/alerts/{alert_id}").json()
    assert body["rule"]["name"] == "queue-backlog"
    assert body["events"][0]["type"] == "pending"
    assert client.get("/api/v1/alerts/9999").status_code == 404
