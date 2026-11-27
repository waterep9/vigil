#!/usr/bin/env python
"""故障与并发演练：对着真实运行的服务逐条验证关键路径。

不依赖 pytest，也不碰内部对象——全部走 HTTP，所以它验证的是"部署后的系统"
而不是"测试里装配好的对象"。每条场景都会打印 PASS/FAIL 与关键数字。

    python scripts/scenarios.py --base http://127.0.0.1:8080 --token dev-admin-token
"""

from __future__ import annotations

import argparse
import json
import threading
import time
import uuid

import httpx

BASE = "http://127.0.0.1:8080"
TOKEN = "dev-admin-token"
CLIENT: httpx.Client | None = None
SUFFIX = uuid.uuid4().hex[:6]
NOW = lambda: int(time.time() * 1000)  # noqa: E731


def api(method: str, path: str, **kwargs):
    assert CLIENT is not None
    response = CLIENT.request(method, path, **kwargs)
    if response.status_code >= 400:
        raise AssertionError(f"{method} {path} -> {response.status_code} {response.text[:300]}")
    return response.json()


def ingest(samples, batch_id=None):
    return api("POST", "/api/v1/ingest", json={"batch_id": batch_id, "samples": samples})


def evaluate():
    api("POST", "/api/v1/admin/evaluate")


def wait_for(fn, timeout=25.0, interval=0.4):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    return last


def point(metric, labels, value, ts=None):
    return {"metric": metric, "labels": labels, "value": value, "ts": ts or NOW()}


# --------------------------------------------------------------------- scenarios
def scenario_idempotent():
    ts = NOW()
    batch = uuid.uuid4().hex
    samples = [point("sc_idem", {"host": "a"}, 1.0, ts)]
    first = ingest(samples, batch_id=batch)
    second = ingest(samples, batch_id=batch)
    assert first["accepted"] == 1 and first["duplicate"] is False, first
    assert second["duplicate"] is True, second
    return f"第二批 duplicate=True，accepted 未重复计数（{second['accepted']}）"


def scenario_validation():
    ts = NOW()
    result = ingest(
        [
            point("sc_valid", {"host": "a"}, 1.0, ts),
            {"metric": "bad metric", "labels": {}, "value": 1, "ts": ts},
            {"metric": "sc_valid", "labels": {"host": "b"}, "value": "x", "ts": ts},
            point("sc_valid", {"host": "c"}, 1.0, ts + 86_400_000),
        ]
    )
    assert result["accepted"] == 1, result
    assert [r["index"] for r in result["rejected"]] == [1, 2, 3], result
    return f"1 条写入成功，3 条被逐条拒绝并给出索引：{[r['reason'][:18] for r in result['rejected']]}"


def scenario_concurrent_same_ts():
    metric, ts = "sc_race", NOW()
    errors: list[str] = []

    def worker(value: int):
        try:
            ingest([point(metric, {"host": "race"}, float(value), ts)])
        except Exception as exc:  # pragma: no cover
            errors.append(str(exc))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors, errors

    series = api("GET", "/api/v1/series", params={"match[]": metric})["series"]
    assert len(series) == 1, series
    result = api("GET", "/api/v1/query", params={"query": metric, "time": ts})
    value = result["series"][0]["value"][1]
    assert 0 <= value <= 7, value
    return f"8 个并发同 ts 写入合并为 1 条序列，最终值 {value}（后写覆盖）"


def scenario_oversized_batch():
    response = CLIENT.post(
        "/api/v1/ingest", json={"samples": [point("sc_big", {}, 1.0) for _ in range(5001)]}
    )
    assert response.status_code == 413, response.status_code
    return "5001 条样本被拒绝（413），提示拆分批次"


def scenario_alert_lifecycle():
    name = f"sc-state-{SUFFIX}"
    api(
        "POST",
        "/api/v1/rules",
        json={
            "name": name,
            "expression": 'max(sc_gauge) by (host) > 10',
            "for_ms": 3000,
            "severity": "warning",
            "group": "drill",
            "summary": "演练：状态机",
        },
    )
    ingest([point("sc_gauge", {"host": "a"}, 50.0)])
    evaluate()
    alerts = api("GET", "/api/v1/alerts", params={"state": "pending"})["alerts"]
    assert any(a["rule_name"] == name for a in alerts), "首次命中应为 pending"

    time.sleep(3.2)
    evaluate()
    firing = wait_for(
        lambda: [
            a
            for a in api("GET", "/api/v1/alerts", params={"state": "firing"})["alerts"]
            if a["rule_name"] == name
        ]
    )
    assert firing, "持续时间满足后应进入 firing"

    ingest([point("sc_gauge", {"host": "a"}, 0.0)])
    evaluate()
    resolved = wait_for(
        lambda: [
            a
            for a in api("GET", "/api/v1/alerts", params={"state": "resolved"})["alerts"]
            if a["rule_name"] == name
        ]
    )
    assert resolved, "条件消失后应 resolved"
    events = api("GET", f"/api/v1/alerts/{resolved[0]['id']}")["events"]
    types = [e["type"] for e in events]
    assert types == ["pending", "firing", "resolved"], types
    return f"pending → firing(for=3s) → resolved，事件序列 {types}"


def scenario_webhook_retry_dead():
    name = f"sc-retry-{SUFFIX}"
    channel = api(
        "POST",
        "/api/v1/channels",
        json={
            "name": f"bad-hook-{SUFFIX}",
            "kind": "webhook",
            "url": "http://127.0.0.1:9/unreachable",
            "max_attempts": 2,
        },
    )
    api(
        "POST",
        "/api/v1/rules",
        json={
            "name": name,
            "expression": "sc_retry > 0",
            "for_ms": 0,
            "severity": "critical",
            "group": "drill",
            "summary": "演练：重试",
        },
    )
    ingest([point("sc_retry", {"job": "x"}, 1.0)])
    evaluate()
    notifications = wait_for(
        lambda: [
            n
            for n in api("GET", "/api/v1/notifications", params={"limit": 50})["notifications"]
            if n["channel_id"] == channel["id"] and n["status"] == "dead"
        ],
        timeout=30,
    )
    assert notifications, "不可达 webhook 应重试到死信"
    item = notifications[0]
    assert item["attempts"] >= 2, item
    assert item["last_error"], item
    return f"不可达下游重试 {item['attempts']} 次后落死信：{item['last_error'][:40]}"


def scenario_silence():
    name = f"sc-silence-{SUFFIX}"
    channel = api(
        "POST", "/api/v1/channels", json={"name": f"demo-sil-{SUFFIX}", "kind": "demo"}
    )
    api(
        "POST",
        "/api/v1/rules",
        json={
            "name": name,
            "expression": "sc_silence > 0",
            "for_ms": 0,
            "severity": "info",
            "group": "drill",
        },
    )
    now = NOW()
    api(
        "POST",
        "/api/v1/silences",
        json={
            "matchers": [{"name": "svc", "op": "=", "value": "silenced"}],
            "starts_at": now - 1000,
            "ends_at": now + 300_000,
            "comment": "演练静默",
        },
    )
    ingest([point("sc_silence", {"svc": "silenced"}, 5.0)])
    evaluate()

    before = api("GET", "/api/v1/notifications")["recent_demo_deliveries"]
    time.sleep(2)
    after = api("GET", "/api/v1/notifications")["recent_demo_deliveries"]
    assert len(after) == len(before), "静默内的通知不应投递"

    alert = [
        a for a in api("GET", "/api/v1/alerts", params={"state": "firing"})["alerts"]
        if a["rule_name"] == name
    ]
    assert alert, "静默不应阻止告警状态迁移"
    suppressed = [
        n for n in api("GET", "/api/v1/notifications", params={"limit": 100})["notifications"]
        if n["channel_id"] == channel["id"] and n["status"] == "suppressed"
    ]
    assert suppressed, "应记录被静默的通知"
    return f"告警仍 firing，通知落 suppressed（{suppressed[0]['suppressed']}），未投递"


def scenario_compaction():
    metric = "sc_compact"
    now = NOW()
    base = now - 3_600_000
    samples = []
    for i in range(61):
        samples.append(point(metric, {"host": "a"}, 100 + i, base + i * 60_000))
    for i in range(0, len(samples), 500):
        ingest(samples[i : i + 500])

    start, end = base, base + 3_600_000
    before = api(
        "GET",
        "/api/v1/query_range",
        params={"query": metric, "start": start, "end": end, "step": "60s"},
    )["series"][0]["points"]

    report = api("POST", "/api/v1/admin/compact")
    assert report["sealed_blocks"] >= 1, report

    after = api(
        "GET",
        "/api/v1/query_range",
        params={"query": metric, "start": start, "end": end, "step": "60s"},
    )["series"][0]["points"]
    assert before == after, "封存后查询结果必须完全一致"

    rollup = api(
        "GET",
        "/api/v1/query_rollup",
        params={"metric": metric, "start": start, "end": end, "step": 300_000},
    )
    assert rollup["series"] and rollup["series"][0]["points"], rollup
    return (
        f"封存 {report['sealed_blocks']} 个 block，压缩比 {report['compression_ratio']}x，"
        f"查询结果逐点一致，rollup 桶数 {len(rollup['series'][0]['points'])}"
    )


def scenario_query_guard():
    now = NOW()
    response = CLIENT.get(
        "/api/v1/query_range",
        params={"query": "sc_compact", "start": now - 86_400_000, "end": now, "step": "1s"},
    )
    assert response.status_code == 422, response.status_code
    response = CLIENT.get(
        "/api/v1/query_range",
        params={"query": "sum(", "start": now - 60_000, "end": now, "step": "15s"},
    )
    assert response.status_code == 422, response.status_code
    return "1s 步长 / 非法表达式均被 422 拒绝，不会拖垮进程"


def scenario_missing_metric_isolated():
    name = f"sc-empty-{SUFFIX}"
    api(
        "POST",
        "/api/v1/rules",
        json={
            "name": name,
            "expression": "no_such_metric_xyz > 1",
            "for_ms": 0,
            "severity": "info",
            "group": "drill",
        },
    )
    evaluate()
    detail = api("GET", f"/api/v1/rules/{[r['id'] for r in api('GET', '/api/v1/rules')['rules'] if r['name'] == name][0]}")
    assert detail["last_error"] is None, detail["last_error"]
    assert detail["alerts"] == [], detail["alerts"]
    return "引用不存在的指标不报错、不产生告警，规则继续正常评估"


SCENARIOS = [
    ("写入幂等（batch_id 重放）", scenario_idempotent),
    ("逐条校验与拒绝原因", scenario_validation),
    ("并发同 ts 写入收敛", scenario_concurrent_same_ts),
    ("超大批次拒绝", scenario_oversized_batch),
    ("告警状态机 pending→firing→resolved", scenario_alert_lifecycle),
    ("下游不可达：重试到死信", scenario_webhook_retry_dead),
    ("静默窗口抑制通知", scenario_silence),
    ("封存压缩与查询一致性", scenario_compaction),
    ("查询保护", scenario_query_guard),
    ("缺失指标不污染评估", scenario_missing_metric_isolated),
]


def main() -> int:
    global BASE, TOKEN, CLIENT
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default=BASE)
    parser.add_argument("--token", default=TOKEN)
    args = parser.parse_args()
    BASE, TOKEN = args.base.rstrip("/"), args.token
    CLIENT = httpx.Client(base_url=BASE, timeout=30.0, headers={"X-API-Token": TOKEN})

    api("GET", "/api/v1/healthz")
    results = []
    for title, fn in SCENARIOS:
        began = time.perf_counter()
        try:
            detail = fn()
            ok = True
        except Exception as exc:
            detail = f"{type(exc).__name__}: {exc}"
            ok = False
        elapsed = (time.perf_counter() - began) * 1000
        results.append({"scenario": title, "ok": ok, "detail": detail, "ms": round(elapsed)})
        print(f"[{'PASS' if ok else 'FAIL'}] {title} ({elapsed:.0f}ms)\n       {detail}")

    passed = sum(1 for r in results if r["ok"])
    print(f"\n{passed}/{len(results)} 项通过")
    print(json.dumps(results, ensure_ascii=False, indent=2))
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
