"""审计日志与后台任务租约。

审计记录所有"改变系统行为"的写操作（规则、通道、静默、告警认领、手动压缩），
读操作不落审计，避免日志被查询刷爆。租约表用于后台任务互斥（见 compactor）。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

from .db import Database


class AuditStore:
    def __init__(self, db: Database):
        self.db = db

    def log(
        self,
        *,
        actor: str,
        role: str,
        action: str,
        target: str,
        detail: dict | None = None,
        now: int,
    ) -> None:
        self.db.execute(
            "INSERT INTO audit_log(at, actor, role, action, target, detail) VALUES(?,?,?,?,?,?)",
            (
                now,
                actor,
                role,
                action,
                target,
                json.dumps(detail or {}, ensure_ascii=False, separators=(",", ":")),
            ),
        )

    def list(self, *, limit: int = 100, action: str | None = None) -> list[dict[str, Any]]:
        if action:
            rows = self.db.query_all(
                "SELECT * FROM audit_log WHERE action = ? ORDER BY id DESC LIMIT ?",
                (action, limit),
            )
        else:
            rows = self.db.query_all(
                "SELECT * FROM audit_log ORDER BY id DESC LIMIT ?", (limit,)
            )
        return [
            {
                "id": int(row["id"]),
                "at": int(row["at"]),
                "actor": str(row["actor"]),
                "role": str(row["role"]),
                "action": str(row["action"]),
                "target": str(row["target"]),
                "detail": json.loads(row["detail"] or "{}"),
            }
            for row in rows
        ]


class LeaseStore:
    """基于单表的分布式互斥租约。

    只做"同一时刻只有一个 worker 执行封存"这一件事，因此不需要 Redis：
    条件 UPDATE + 过期时间足够，且随主库一起备份。
    """

    def __init__(self, db: Database):
        self.db = db

    def acquire(self, name: str, *, ttl_ms: int, now: int) -> str | None:
        owner = uuid.uuid4().hex[:12]
        with self.db.tx() as conn:
            conn.execute(
                "INSERT INTO leases(name, owner, expires_at) VALUES(?,?,?) "
                "ON CONFLICT(name) DO UPDATE SET owner = excluded.owner, "
                "expires_at = excluded.expires_at "
                "WHERE leases.expires_at < ?",
                (name, owner, now + ttl_ms, now),
            )
            row = conn.execute(
                "SELECT owner FROM leases WHERE name = ?", (name,)
            ).fetchone()
        if row is not None and str(row["owner"]) == owner:
            return owner
        return None

    def release(self, name: str, owner: str) -> None:
        self.db.execute("DELETE FROM leases WHERE name = ? AND owner = ?", (name, owner))
