"""通知分发器：按租约取任务、投递、失败退避、落死信。

投递通道抽象成 ``deliver(kind, url, payload)``，默认实现：
* ``webhook``：HTTP POST JSON，2xx 视为成功；
* ``demo``：写入本地 ``demo_deliveries`` 表（用于本地端到端验证，不依赖外网）。

退避策略：``base * 2 ** attempts``，上限 ``notify_max_backoff_ms``。
不是纯指数——一个持续失败的下游不应该被无限期拖住队列，因此有 max_attempts 上限，
到顶后落 ``dead``，由控制台展示并可人工重放（重放即把 status 改回 queued）。
"""

from __future__ import annotations

import json
from typing import Callable

from ..config import Settings
from ..storage.notify import NotifyStore
from .stats import Counters

Sender = Callable[[str, str, dict], None]


class DispatchError(RuntimeError):
    pass


def http_sender(kind: str, url: str, payload: dict) -> None:
    import httpx

    if not url:
        raise DispatchError("webhook 通道缺少 url")
    response = httpx.post(url, json=payload, timeout=5.0)
    if response.status_code >= 300:
        raise DispatchError(f"HTTP {response.status_code}")


class NotificationDispatcher:
    def __init__(
        self,
        *,
        store: NotifyStore,
        settings: Settings,
        counters: Counters,
        sender: Sender | None = None,
    ):
        self.store = store
        self.settings = settings
        self.counters = counters
        self.sender = sender or http_sender
        self.base_backoff_ms = 1_000

    def dispatch_due(self, now: int, *, limit: int = 50) -> dict[str, int]:
        stats = {"claimed": 0, "delivered": 0, "retried": 0, "dead": 0, "skipped": 0}
        self.store.reclaim_stale(now)

        for item in self.store.due(now, limit=limit):
            if not self.store.claim(int(item["id"]), now, self.settings.notify_lease_ms):
                stats["skipped"] += 1
                continue
            stats["claimed"] += 1

            kind = str(item["channel_kind"])
            if kind == "demo":
                self.store.record_demo_delivery(
                    int(item["channel_id"]), str(item["payload"]), now
                )
                self.store.mark_delivered(int(item["id"]), now)
                stats["delivered"] += 1
                self.counters.inc("notifications_delivered_total")
                continue

            payload = json.loads(item["payload"])
            try:
                self.sender(kind, str(item["channel_url"]), payload)
            except Exception as exc:  # 下游异常一律转重试，不能冒泡到 worker 线程
                attempts = int(item["attempts"]) + 1
                if attempts >= int(item["max_attempts"]):
                    self.store.mark_dead(int(item["id"]), error=str(exc), now=now)
                    stats["dead"] += 1
                    self.counters.inc("notifications_dead_total")
                else:
                    delay = min(
                        self.base_backoff_ms * (2 ** (attempts - 1)),
                        self.settings.notify_max_backoff_ms,
                    )
                    self.store.mark_retry(
                        int(item["id"]), next_at=now + delay, error=str(exc), now=now
                    )
                    stats["retried"] += 1
                    self.counters.inc("notifications_retried_total")
                continue

            self.store.mark_delivered(int(item["id"]), now)
            stats["delivered"] += 1
            self.counters.inc("notifications_delivered_total")

        return stats

    def replay(self, notification_id: int, now: int) -> bool:
        """人工重放死信：重置为 queued，清空租约与错误。"""
        return self.store.requeue(notification_id, now)
