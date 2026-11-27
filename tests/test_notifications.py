from __future__ import annotations

from conftest import push

RULE = {
    "name": "depth",
    "expression": "queue_depth > 5",
    "for_ms": 0,
    "severity": "critical",
    "group": "g",
    "summary": "深度过高",
}


def setup(client, runtime, clock, *, kind="webhook", max_attempts=2):
    client.post("/api/v1/rules", json=RULE)
    channel = client.post(
        "/api/v1/channels",
        json={
            "name": "hook",
            "kind": kind,
            "url": "http://127.0.0.1:9/hook",
            "max_attempts": max_attempts,
        },
    ).json()
    now = clock.now_ms()
    push(runtime, [{"metric": "queue_depth", "labels": {"service": "api"}, "value": 50, "ts": now}], now=now)
    runtime.tick_evaluate(now)
    return channel


def only_notification(runtime):
    items = runtime.notify.list_notifications()
    assert len(items) == 1
    return items[0]


def test_delivery_success_records_attempt(client, runtime, clock):
    setup(client, runtime, clock)
    sent = []

    def sender(kind, url, payload):
        sent.append((kind, url, payload))

    runtime.dispatcher.sender = sender
    stats = runtime.tick_dispatch(clock.now_ms())
    assert stats["delivered"] == 1
    notification = only_notification(runtime)
    assert notification["status"] == "delivered"
    assert notification["attempts"] == 1
    assert sent[0][2]["alert"]["labels"]["service"] == "api"
    assert sent[0][2]["status"] == "firing"


def test_retry_backoff_then_dead(client, runtime, clock):
    setup(client, runtime, clock, max_attempts=2)
    attempts = []

    def failing(kind, url, payload):
        attempts.append(clock.now_ms())
        raise RuntimeError("connection refused")

    runtime.dispatcher.sender = failing
    now = clock.now_ms()
    assert runtime.tick_dispatch(now)["retried"] == 1

    notification = only_notification(runtime)
    assert notification["status"] == "queued"
    assert notification["attempts"] == 1
    assert notification["next_attempt_at"] == now + 1_000
    assert "connection refused" in notification["last_error"]

    # 未到退避时间：不会被取走
    assert runtime.tick_dispatch(now)["claimed"] == 0
    assert len(attempts) == 1

    clock.advance(1_000)
    stats = runtime.tick_dispatch(clock.now_ms())
    assert stats["dead"] == 1
    assert only_notification(runtime)["status"] == "dead"
    assert len(attempts) == 2


def test_backoff_is_exponential(client, runtime, clock):
    setup(client, runtime, clock, max_attempts=5)
    runtime.dispatcher.sender = lambda *a: (_ for _ in ()).throw(RuntimeError("x"))

    runtime.tick_dispatch(clock.now_ms())
    first_next = only_notification(runtime)["next_attempt_at"]
    assert first_next - clock.now_ms() == 1_000
    clock.advance(1_000)
    runtime.tick_dispatch(clock.now_ms())
    second_next = only_notification(runtime)["next_attempt_at"]
    assert second_next - clock.now_ms() == 2_000


def test_replay_dead_notification(client, runtime, clock):
    setup(client, runtime, clock, max_attempts=1)
    runtime.dispatcher.sender = lambda *a: (_ for _ in ()).throw(RuntimeError("boom"))
    runtime.tick_dispatch(clock.now_ms())
    notification = only_notification(runtime)
    assert notification["status"] == "dead"

    response = client.post(f"/api/v1/notifications/{notification['id']}/replay")
    assert response.status_code == 200
    assert only_notification(runtime)["status"] == "queued"

    runtime.dispatcher.sender = lambda *a: None
    runtime.tick_dispatch(clock.now_ms())
    assert only_notification(runtime)["status"] == "delivered"


def test_replay_rejects_non_dead(client, runtime, clock):
    setup(client, runtime, clock)
    notification = only_notification(runtime)
    response = client.post(f"/api/v1/notifications/{notification['id']}/replay")
    assert response.status_code == 409


def test_demo_channel_delivery(client, runtime, clock):
    setup(client, runtime, clock, kind="demo")
    stats = runtime.tick_dispatch(clock.now_ms())
    assert stats["delivered"] == 1
    deliveries = runtime.notify.demo_deliveries()
    assert len(deliveries) == 1
    assert deliveries[0]["payload"]["rule"]["name"] == "depth"


def test_claim_is_exclusive(runtime):
    now = runtime.clock.now_ms()
    channel = runtime.notify.create_channel(
        name="c", kind="demo", url="", max_attempts=3, enabled=True, now=now
    )
    runtime.notify.enqueue(
        dedup_key="k1",
        alert_id=1,
        rule_id=1,
        channel=channel,
        state="firing",
        payload={"a": 1},
        now=now,
    )
    notification = runtime.notify.list_notifications()[0]
    assert runtime.notify.claim(notification["id"], now, 30_000) is True
    assert runtime.notify.claim(notification["id"], now, 30_000) is False


def test_stale_sending_is_reclaimed(client, runtime, clock):
    setup(client, runtime, clock, kind="demo")
    notification = only_notification(runtime)
    now = clock.now_ms()
    runtime.notify.claim(notification["id"], now, 1_000)
    assert runtime.notify.list_notifications()[0]["status"] == "sending"

    reclaimed = runtime.notify.reclaim_stale(now + 2_000)
    assert reclaimed == 1
    assert runtime.notify.list_notifications()[0]["status"] == "queued"


def test_disabled_channel_not_dispatched(client, runtime, clock):
    channel = setup(client, runtime, clock, kind="demo")
    client.patch(f"/api/v1/channels/{channel['id']}", params={"enabled": False})
    stats = runtime.tick_dispatch(clock.now_ms())
    assert stats["claimed"] == 0
    assert runtime.notify.demo_deliveries() == []


def test_enqueue_is_idempotent(runtime):
    now = runtime.clock.now_ms()
    channel = runtime.notify.create_channel(
        name="c", kind="demo", url="", max_attempts=3, enabled=True, now=now
    )
    kwargs = dict(
        dedup_key="dup-key",
        alert_id=1,
        rule_id=1,
        channel=channel,
        state="firing",
        payload={"a": 1},
        now=now,
    )
    assert runtime.notify.enqueue(**kwargs) is True
    assert runtime.notify.enqueue(**kwargs) is False
    assert runtime.notify.stats()["queued"] == 1


def test_channel_validation(client):
    assert (
        client.post("/api/v1/channels", json={"name": "x", "kind": "sms", "url": ""}).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/channels", json={"name": "y", "kind": "demo", "max_attempts": 50}
        ).status_code
        == 422
    )
    client.post("/api/v1/channels", json={"name": "z", "kind": "demo"})
    assert client.post("/api/v1/channels", json={"name": "z", "kind": "demo"}).status_code == 409


def test_channel_test_endpoint(client):
    channel = client.post("/api/v1/channels", json={"name": "d", "kind": "demo"}).json()
    response = client.post(f"/api/v1/channels/{channel['id']}/test")
    assert response.status_code == 200
    assert response.json()["ok"] is True


def test_test_endpoint_reports_downstream_failure(client, runtime):
    channel = client.post(
        "/api/v1/channels", json={"name": "h", "kind": "webhook", "url": "http://127.0.0.1:9/x"}
    ).json()
    runtime.dispatcher.sender = lambda *a: (_ for _ in ()).throw(RuntimeError("down"))
    body = client.post(f"/api/v1/channels/{channel['id']}/test").json()
    assert body["ok"] is False
    assert "down" in body["error"]


def test_channel_delete(client):
    channel = client.post("/api/v1/channels", json={"name": "tmp", "kind": "demo"}).json()
    assert client.delete(f"/api/v1/channels/{channel['id']}").status_code == 200
    assert client.delete(f"/api/v1/channels/{channel['id']}").status_code == 404


def test_channel_toggle_persists(client, runtime):
    channel = client.post("/api/v1/channels", json={"name": "sw", "kind": "demo"}).json()
    assert channel["enabled"] is True

    off = client.patch(f"/api/v1/channels/{channel['id']}", params={"enabled": "false"})
    assert off.status_code == 200
    assert off.json() == {"id": channel["id"], "enabled": False}
    # 落库而不是只改内存
    assert runtime.notify.get_channel(channel["id"]).enabled is False

    on = client.patch(f"/api/v1/channels/{channel['id']}", params={"enabled": "true"})
    assert on.json()["enabled"] is True
    assert runtime.notify.get_channel(channel["id"]).enabled is True

    assert client.patch("/api/v1/channels/999999", params={"enabled": "true"}).status_code == 404
