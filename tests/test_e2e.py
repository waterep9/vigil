"""端到端：灌演示数据 → 触发告警 → 投递通知 → 查询历史 → 封存下采样 → 恢复。"""

from __future__ import annotations

from conftest import push


def test_full_lifecycle(client, runtime, clock):
    now = clock.now_ms()

    boot = client.post("/api/v1/admin/bootstrap")
    assert boot.status_code == 200, boot.text
    body = boot.json()
    assert body["ingested_samples"] == 3 * 3 * 61
    assert body["recovery_check"]["series"] >= 9

    alerts = client.get("/api/v1/alerts").json()
    assert alerts["summary"]["firing"] == 2, alerts
    states = {alert["rule_name"]: alert["state"] for alert in alerts["alerts"]}
    assert states["checkout-error-rate"] == "firing"
    assert states["queue-backlog"] == "firing"

    assert client.post("/api/v1/admin/evaluate").status_code == 200
    runtime.tick_dispatch(now)
    deliveries = runtime.notify.demo_deliveries()
    assert len(deliveries) == 2
    assert {item["payload"]["rule"]["name"] for item in deliveries} == {
        "checkout-error-rate",
        "queue-backlog",
    }

    # 查询：range 应返回 61 个点
    start = now - 3_600_000
    result = client.get(
        "/api/v1/query_range",
        params={
            "query": 'http_requests_total{service="checkout"}',
            "start": start,
            "end": now - 60_000,
            "step": "60s",
        },
    )
    assert result.status_code == 200, result.text
    series = result.json()["series"]
    assert len(series) == 1
    assert len(series[0]["points"]) == 60

    # 列表与标签
    assert client.get("/api/v1/labels").json()["labels"]
    values = client.get("/api/v1/label/service/values").json()["values"]
    assert values == ["api", "checkout", "web"]
    matched = client.get("/api/v1/series", params={"match[]": 'http_errors_total{service=~"c.*"}'})
    assert matched.json()["count"] == 1

    # 封存后 head + block 仍合并读得到历史
    ids = runtime.series.match("http_requests_total", [])
    before_rows = sum(len(v) for v in runtime.samples.fetch(ids, start, now).values())
    compact = client.post("/api/v1/admin/compact").json()
    assert compact["sealed_blocks"] >= 1
    assert compact["compression_ratio"] > 1.0
    assert runtime.samples.stats()["blocks"] >= 1
    after_rows = sum(len(v) for v in runtime.samples.fetch(ids, start, now).values())
    assert after_rows == before_rows

    rollup = client.get(
        "/api/v1/query_rollup",
        params={
            "metric": "http_requests_total",
            "start": start,
            "end": now - 300_000,
            "step": 300_000,
            "match[]": 'http_requests_total{service="checkout"}',
        },
    )
    assert rollup.status_code == 200, rollup.text
    assert rollup.json()["series"][0]["points"], "封存后应有下采样点"


def test_recovery_resolves_alert(client, runtime, clock):
    client.post("/api/v1/admin/bootstrap")
    assert client.get("/api/v1/alerts", params={"state": "firing"}).json()["count"] == 2

    clock.advance(60_000)
    later = clock.now_ms()
    push(
        runtime,
        [
            {"metric": "queue_depth", "labels": {"service": svc, "env": "prod"}, "value": 1.0, "ts": later}
            for svc in ("api", "web", "checkout")
        ],
        now=later,
    )
    runtime.tick_evaluate(later)
    firing = client.get("/api/v1/alerts", params={"state": "firing"}).json()["alerts"]
    assert [alert["rule_name"] for alert in firing] == ["checkout-error-rate"]
    resolved = client.get("/api/v1/alerts", params={"state": "resolved"}).json()
    assert resolved["count"] == 1

    runtime.tick_dispatch(later)
    statuses = [item["payload"]["status"] for item in runtime.notify.demo_deliveries()]
    assert "resolved" in statuses


def test_overview_and_self_metrics(client, runtime, clock):
    client.post("/api/v1/admin/bootstrap")
    overview = client.get("/api/v1/overview").json()
    assert overview["rules"] == 2
    assert overview["ingest"]["samples"] > 0
    assert overview["storage"]["head_samples"] > 0
    assert overview["recent_events"]

    stats = client.get("/api/v1/self/stats").json()
    assert stats["series"] >= 9
    assert "counters" in stats

    text = client.get("/api/v1/self/metrics").text
    assert "vigil_series_total" in text
    assert 'vigil_alerts{state="firing"}' in text
    assert "vigil_ingest_samples_total" in text

    assert client.get("/api/v1/readyz").json()["status"] == "ready"


def test_openapi_available(client):
    spec = client.get("/openapi.json").json()
    assert "/api/v1/ingest" in spec["paths"]
    assert "/api/v1/query_range" in spec["paths"]


def test_console_page_served(client):
    page = client.get("/")
    assert page.status_code == 200
    assert "Vigil" in page.text
