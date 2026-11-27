"""演示数据：一条命令把系统灌成"有故事"的状态。

生成最后一小时的三个服务指标（请求计数、错误计数、队列深度），其中 checkout
在最后 12 分钟出现错误和积压，于是：
* 错误率规则进入 firing（for=60s 会先经历 pending）；
* 队列积压规则立即 firing；
* demo 通道会真的收到两条通知，方便观察端到端链路。

数据是确定性伪随机（固定种子），每次 bootstrap 出来的形状一致，便于截图与回归。
"""

from __future__ import annotations

import random
from typing import Any


SERVICES = ("api", "web", "checkout")


def seed(runtime, now: int, *, minutes: int = 60) -> dict[str, Any]:
    minute = 60_000
    base = now - (now % minute)

    rng = random.Random(20261127)
    counters = {svc: {"requests": 1000.0, "errors": 5.0} for svc in SERVICES}
    samples: list[dict[str, Any]] = []

    for offset in range(minutes, -1, -1):
        ts = base - offset * minute
        unhealthy = offset <= 12
        for svc in SERVICES:
            requests = 60 + rng.random() * 40
            errors = rng.random() * 0.6
            depth = 8 + rng.random() * 6
            if svc == "checkout" and unhealthy:
                errors += 3.5 + rng.random() * 5
                depth = 60 + (12 - offset) * 14 + rng.random() * 10
            elif svc == "web" and unhealthy:
                depth = 20 + (12 - offset) * 3

            counters[svc]["requests"] += requests
            counters[svc]["errors"] += errors

            samples.append(
                {
                    "metric": "http_requests_total",
                    "labels": {"service": svc, "env": "prod"},
                    "value": round(counters[svc]["requests"], 3),
                    "ts": ts,
                }
            )
            samples.append(
                {
                    "metric": "http_errors_total",
                    "labels": {"service": svc, "env": "prod"},
                    "value": round(counters[svc]["errors"], 3),
                    "ts": ts,
                }
            )
            samples.append(
                {
                    "metric": "queue_depth",
                    "labels": {"service": svc, "env": "prod"},
                    "value": round(depth, 3),
                    "ts": ts,
                }
            )

    ingested = 0
    for i in range(0, len(samples), 500):
        chunk = samples[i : i + 500]
        result = runtime.ingest.ingest(
            actor="bootstrap",
            payload=chunk,
            batch_id=f"bootstrap-{now}-{i}",
            now=now,
        )
        ingested += result.accepted

    if not runtime.notify.list_channels():
        runtime.notify.create_channel(
            name="demo-local",
            kind="demo",
            url="",
            max_attempts=3,
            enabled=True,
            now=now,
        )

    rules = [
        {
            "name": "checkout-error-rate",
            "expression": 'sum(rate(http_errors_total{service="checkout"}[5m])) > 0.05',
            "for_ms": 60_000,
            "severity": "critical",
            "group": "payment",
            "summary": "checkout 错误率异常",
            "description": "近 5 分钟错误增速超过 0.05/s，检查下游支付通道。",
        },
        {
            "name": "queue-backlog",
            "expression": "max(queue_depth) by (service) > 100",
            "for_ms": 0,
            "severity": "warning",
            "group": "capacity",
            "summary": "队列积压超过 100",
            "description": "单服务队列深度超过阈值，消费能力可能不足。",
        },
    ]
    created_rules = []
    for item in rules:
        if runtime.rules_store.get_by_name(item["name"]):
            continue
        rule = runtime.rules_store.create(
            name=item["name"],
            expression=item["expression"],
            for_ms=item["for_ms"],
            severity=item["severity"],
            group_name=item["group"],
            summary=item["summary"],
            description=item["description"],
            enabled=True,
            now=now,
        )
        created_rules.append(rule.as_dict())

    # 先按 65 秒前评估一次，让带 for 的规则在下一轮满足持续时间后直接进入 firing，
    # 这样"刚灌完数据"就能看到 firing 而不是 pending。
    runtime.tick_evaluate(now - 65_000)
    evaluations = runtime.tick_evaluate(now)
    dispatch = runtime.tick_dispatch(now)

    return {
        "ingested_samples": ingested,
        "windows": minutes,
        "services": list(SERVICES),
        "rules_created": [r["name"] for r in created_rules],
        "evaluations": evaluations,
        "dispatch": dispatch,
        "recovery_check": {
            "series": runtime.series.count(),
            "alerts": runtime.alerts.count_by_state(),
        },
    }

