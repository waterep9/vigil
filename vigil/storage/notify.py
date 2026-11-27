"""通知通道与通知队列（事务性 Outbox）。

为什么用 Outbox 而不是"评估时直接发 HTTP"
----------------------------------------
规则评估是短事务 + 周期任务，如果把 HTTP 调用塞进评估循环，一次 5s 超时就会让整个
评估轮次漂移。这里把"要发的通知"先落库（与告警迁移同库同事务语义），再由独立的
dispatcher 按租约取任务投递：

* ``dedup_key`` 唯一约束天然幂等——同一告警同一次状态迁移只会入队一条；
* 失败按指数退避重排（1s, 2s, 4s ... 上限可配），超过 ``max_attempts`` 落死信；
* ``claim`` 用条件 UPDATE 抢占，多 worker 也不会重复投递；
* 命中静默窗口的通知直接落 ``suppressed``，不占重试预算。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from .db import Database

CHANNEL_KINDS = {"webhook", "demo"}


class ChannelError(ValueError):
    pass


@dataclass(frozen=True)
class Channel:
    id: int
    name: str
    kind: str
    url: str
    enabled: bool
    max_attempts: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": self.kind,
            "url": self.url,
            "enabled": self.enabled,
            "max_attempts": self.max_attempts,
        }


class NotifyStore:
    def __init__(self, db: Database):
        self.db = db

    # ------------------------------------------------------------ channels
    def create_channel(
        self, *, name: str, kind: str, url: str, max_attempts: int, enabled: bool, now: int
    ) -> Channel:
        if kind not in CHANNEL_KINDS:
            raise ChannelError(f"通道类型必须属于 {sorted(CHANNEL_KINDS)}")
        if max_attempts < 1 or max_attempts > 20:
            raise ChannelError("max_attempts 必须在 1..20 之间")
        with self.db.tx() as conn:
            cur = conn.execute(
                "INSERT INTO channels(name, kind, url, enabled, max_attempts, created_at) "
                "VALUES(?,?,?,?,?,?)",
                (name, kind, url, 1 if enabled else 0, max_attempts, now),
            )
            channel_id = int(cur.lastrowid)
        channel = self.get_channel(channel_id)
        assert channel is not None
        return channel

    def get_channel(self, channel_id: int) -> Channel | None:
        row = self.db.query_one("SELECT * FROM channels WHERE id = ?", (channel_id,))
        return self._channel(row) if row else None

    def list_channels(self, *, enabled_only: bool = False) -> list[Channel]:
        sql = "SELECT * FROM channels"
        if enabled_only:
            sql += " WHERE enabled = 1"
        sql += " ORDER BY id"
        return [self._channel(row) for row in self.db.query_all(sql)]

    def set_channel_enabled(self, channel_id: int, enabled: bool) -> None:
        self.db.execute(
            "UPDATE channels SET enabled = ? WHERE id = ?", (1 if enabled else 0, channel_id)
        )

    def delete_channel(self, channel_id: int) -> bool:
        with self.db.tx() as conn:
            cur = conn.execute("DELETE FROM channels WHERE id = ?", (channel_id,))
        return cur.rowcount > 0

    # --------------------------------------------------------- notifications
    def enqueue(
        self,
        *,
        dedup_key: str,
        alert_id: int,
        rule_id: int,
        channel: Channel,
        state: str,
        payload: dict,
        now: int,
        suppressed: str | None = None,
    ) -> bool:
        """入队；返回 True 表示新插入（幂等键重复则静默忽略）。"""
        status = "suppressed" if suppressed else "queued"
        with self.db.tx() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO notifications(dedup_key, alert_id, rule_id, channel_id, "
                "state, payload, status, attempts, next_attempt_at, suppressed, created_at, "
                "updated_at) VALUES(?,?,?,?,?,?,?,0,?,?,?,?)",
                (
                    dedup_key,
                    alert_id,
                    rule_id,
                    channel.id,
                    state,
                    json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                    status,
                    now,
                    suppressed,
                    now,
                    now,
                ),
            )
            return cur.rowcount > 0

    def due(self, now: int, limit: int = 50) -> list[dict]:
        rows = self.db.query_all(
            "SELECT n.*, c.kind AS channel_kind, c.url AS channel_url, "
            "c.max_attempts AS max_attempts, c.enabled AS channel_enabled "
            "FROM notifications n JOIN channels c ON c.id = n.channel_id "
            "WHERE n.status = 'queued' AND n.next_attempt_at <= ? "
            "AND c.enabled = 1 AND (n.lease_until IS NULL OR n.lease_until < ?) "
            "ORDER BY n.id LIMIT ?",
            (now, now, limit),
        )
        return [dict(row) for row in rows]

    def claim(self, notification_id: int, now: int, lease_ms: int) -> bool:
        """条件 UPDATE 抢占；返回 False 说明被其它 worker 拿走或已投递。"""
        with self.db.tx() as conn:
            cur = conn.execute(
                "UPDATE notifications SET status = 'sending', lease_until = ?, updated_at = ? "
                "WHERE id = ? AND status = 'queued' "
                "AND (lease_until IS NULL OR lease_until < ?)",
                (now + lease_ms, now, notification_id, now),
            )
            return cur.rowcount == 1

    def mark_delivered(self, notification_id: int, now: int) -> None:
        with self.db.tx() as conn:
            conn.execute(
                "UPDATE notifications SET status = 'delivered', delivered_at = ?, "
                "updated_at = ?, lease_until = NULL, last_error = NULL, "
                "attempts = attempts + 1 WHERE id = ?",
                (now, now, notification_id),
            )

    def mark_retry(
        self, notification_id: int, *, next_at: int, error: str, now: int
    ) -> None:
        with self.db.tx() as conn:
            conn.execute(
                "UPDATE notifications SET status = 'queued', attempts = attempts + 1, "
                "next_attempt_at = ?, last_error = ?, updated_at = ?, lease_until = NULL "
                "WHERE id = ?",
                (next_at, error[:500], now, notification_id),
            )

    def mark_dead(self, notification_id: int, *, error: str, now: int) -> None:
        with self.db.tx() as conn:
            conn.execute(
                "UPDATE notifications SET status = 'dead', attempts = attempts + 1, "
                "last_error = ?, updated_at = ?, lease_until = NULL WHERE id = ?",
                (error[:500], now, notification_id),
            )

    def requeue(self, notification_id: int, now: int) -> bool:
        """人工重放死信：次数清零，立即可投递。"""
        with self.db.tx() as conn:
            cur = conn.execute(
                "UPDATE notifications SET status = 'queued', attempts = 0, "
                "next_attempt_at = ?, lease_until = NULL, last_error = NULL, updated_at = ? "
                "WHERE id = ? AND status = 'dead'",
                (now, now, notification_id),
            )
            return cur.rowcount == 1

    def record_demo_delivery(self, channel_id: int, payload: str, now: int) -> None:
        with self.db.tx() as conn:
            conn.execute(
                "INSERT INTO demo_deliveries(channel_id, payload, received_at) VALUES(?,?,?)",
                (channel_id, payload, now),
            )

    def demo_deliveries(self, limit: int = 50) -> list[dict]:
        rows = self.db.query_all(
            "SELECT id, channel_id, payload, received_at FROM demo_deliveries "
            "ORDER BY id DESC LIMIT ?",
            (limit,),
        )
        return [
            {
                "id": int(r["id"]),
                "channel_id": int(r["channel_id"]),
                "payload": json.loads(r["payload"]),
                "received_at": int(r["received_at"]),
            }
            for r in rows
        ]

    def list_notifications(self, *, status: str | None = None, limit: int = 50) -> list[dict]:
        sql = (
            "SELECT id, dedup_key, alert_id, rule_id, channel_id, state, status, attempts, "
            "next_attempt_at, last_error, suppressed, updated_at, delivered_at "
            "FROM notifications"
        )
        params: list[Any] = []
        if status:
            sql += " WHERE status = ?"
            params.append(status)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        return [dict(row) for row in self.db.query_all(sql, params)]

    def reclaim_stale(self, now: int) -> int:
        """worker 崩溃留下的 sending 状态超过租约后重新入队。"""
        with self.db.tx() as conn:
            cur = conn.execute(
                "UPDATE notifications SET status = 'queued', lease_until = NULL "
                "WHERE status = 'sending' AND lease_until IS NOT NULL AND lease_until < ?",
                (now,),
            )
            return cur.rowcount

    def stats(self) -> dict:
        out = {"queued": 0, "sending": 0, "delivered": 0, "dead": 0, "suppressed": 0}
        for row in self.db.query_all(
            "SELECT status, COUNT(*) AS c FROM notifications GROUP BY status"
        ):
            out[str(row["status"])] = int(row["c"])
        out["oldest_queued_at"] = self.db.scalar(
            "SELECT MIN(created_at) FROM notifications WHERE status = 'queued'"
        )
        return out

    @staticmethod
    def _channel(row) -> Channel:
        return Channel(
            id=int(row["id"]),
            name=str(row["name"]),
            kind=str(row["kind"]),
            url=str(row["url"]),
            enabled=bool(row["enabled"]),
            max_attempts=int(row["max_attempts"]),
        )
