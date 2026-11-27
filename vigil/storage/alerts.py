"""告警实例与状态事件存储。

一个告警实例 = (rule_id, fingerprint)，``fingerprint`` 由标签集合算出。
状态机只允许单调迁移（inactive → pending → firing → resolved），
每次迁移都写一条 ``alert_events``，既有审计价值，也让控制台能画出时间线。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable

from ..domain import labels as L
from .db import Database

STATES = ("pending", "firing", "resolved")


@dataclass(frozen=True)
class Alert:
    id: int
    rule_id: int
    fingerprint: str
    state: str
    labels: L.Labels
    value: float | None
    active_at: int
    fired_at: int | None
    resolved_at: int | None
    last_eval_at: int
    notify_count: int
    ack_at: int | None
    ack_by: str | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "rule_id": self.rule_id,
            "fingerprint": self.fingerprint,
            "state": self.state,
            "labels": dict(self.labels),
            "value": self.value,
            "active_at": self.active_at,
            "fired_at": self.fired_at,
            "resolved_at": self.resolved_at,
            "last_eval_at": self.last_eval_at,
            "notify_count": self.notify_count,
            "ack_at": self.ack_at,
            "ack_by": self.ack_by,
            "duration_ms": (self.resolved_at or self.last_eval_at) - self.active_at,
        }


def _row_to_alert(row) -> Alert:
    return Alert(
        id=int(row["id"]),
        rule_id=int(row["rule_id"]),
        fingerprint=str(row["fingerprint"]),
        state=str(row["state"]),
        labels=L.labels_from_storage(row["labels"]),
        value=row["value"],
        active_at=int(row["active_at"]),
        fired_at=row["fired_at"],
        resolved_at=row["resolved_at"],
        last_eval_at=int(row["last_eval_at"]),
        notify_count=int(row["notify_count"]),
        ack_at=row["ack_at"],
        ack_by=row["ack_by"],
    )


class AlertStore:
    def __init__(self, db: Database):
        self.db = db

    def get(self, alert_id: int) -> Alert | None:
        row = self.db.query_one("SELECT * FROM alerts WHERE id = ?", (alert_id,))
        return _row_to_alert(row) if row else None

    def find(self, rule_id: int, fingerprint: str) -> Alert | None:
        row = self.db.query_one(
            "SELECT * FROM alerts WHERE rule_id = ? AND fingerprint = ?",
            (rule_id, fingerprint),
        )
        return _row_to_alert(row) if row else None

    def list(
        self,
        *,
        state: str | None = None,
        rule_id: int | None = None,
        limit: int = 200,
    ) -> list[Alert]:
        clauses: list[str] = []
        params: list[Any] = []
        if state:
            clauses.append("state = ?")
            params.append(state)
        if rule_id is not None:
            clauses.append("rule_id = ?")
            params.append(rule_id)
        sql = "SELECT * FROM alerts"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY (state = 'firing') DESC, active_at DESC LIMIT ?"
        params.append(limit)
        return [_row_to_alert(row) for row in self.db.query_all(sql, params)]

    def count_by_state(self) -> dict[str, int]:
        out = {state: 0 for state in STATES}
        for row in self.db.query_all("SELECT state, COUNT(*) AS c FROM alerts GROUP BY state"):
            out[str(row["state"])] = int(row["c"])
        return out

    # ------------------------------------------------------------- transitions
    def open(self, rule_id: int, labels: L.Labels, value: float, now: int) -> Alert:
        with self.db.tx() as conn:
            cur = conn.execute(
                "INSERT INTO alerts(rule_id, fingerprint, state, labels, value, active_at, "
                "last_eval_at, notify_count) VALUES(?,?,?,?,?,?,?,0)",
                (
                    rule_id,
                    L.fingerprint(labels),
                    "pending",
                    L.label_key(labels),
                    value,
                    now,
                    now,
                ),
            )
            alert_id = int(cur.lastrowid)
            conn.execute(
                "INSERT INTO alert_events(alert_id, rule_id, type, at, value, detail) "
                "VALUES(?,?,?,?,?,?)",
                (alert_id, rule_id, "pending", now, value, "条件首次命中"),
            )
        alert = self.get(alert_id)
        assert alert is not None
        return alert

    def transition(
        self,
        alert: Alert,
        *,
        state: str,
        now: int,
        value: float | None = None,
        detail: str = "",
    ) -> Alert:
        fired_at = alert.fired_at
        resolved_at = alert.resolved_at
        ack_at, ack_by = alert.ack_at, alert.ack_by
        if state == "firing":
            fired_at = now
        elif state == "resolved":
            resolved_at = now
            ack_at, ack_by = None, None
        with self.db.tx() as conn:
            conn.execute(
                "UPDATE alerts SET state = ?, value = COALESCE(?, value), fired_at = ?, "
                "resolved_at = ?, last_eval_at = ?, ack_at = ?, ack_by = ? WHERE id = ?",
                (state, value, fired_at, resolved_at, now, ack_at, ack_by, alert.id),
            )
            conn.execute(
                "INSERT INTO alert_events(alert_id, rule_id, type, at, value, detail) "
                "VALUES(?,?,?,?,?,?)",
                (alert.id, alert.rule_id, state, now, value, detail),
            )
        updated = self.get(alert.id)
        assert updated is not None
        return updated

    def reactivate(self, alert: Alert, *, value: float, now: int, detail: str = "") -> Alert:
        """已恢复的告警再次命中：复用同一行，重置持续时间计时。"""
        with self.db.tx() as conn:
            conn.execute(
                "UPDATE alerts SET state = 'pending', value = ?, active_at = ?, fired_at = NULL, "
                "resolved_at = NULL, last_eval_at = ?, ack_at = NULL, ack_by = NULL "
                "WHERE id = ?",
                (value, now, now, alert.id),
            )
            conn.execute(
                "INSERT INTO alert_events(alert_id, rule_id, type, at, value, detail) "
                "VALUES(?,?,?,?,?,?)",
                (alert.id, alert.rule_id, "pending", now, value, detail or "条件再次命中"),
            )
        updated = self.get(alert.id)
        assert updated is not None
        return updated

    def touch(self, alert_id: int, value: float, now: int) -> None:
        self.db.execute(
            "UPDATE alerts SET value = ?, last_eval_at = ? WHERE id = ?",
            (value, now, alert_id),
        )

    def bump_notify(self, alert_id: int, count: int = 1) -> None:
        self.db.execute(
            "UPDATE alerts SET notify_count = notify_count + ? WHERE id = ?", (count, alert_id)
        )

    def ack(self, alert_id: int, actor: str, now: int) -> Alert:
        with self.db.tx() as conn:
            conn.execute(
                "UPDATE alerts SET ack_at = ?, ack_by = ? WHERE id = ?", (now, actor, alert_id)
            )
            conn.execute(
                "INSERT INTO alert_events(alert_id, rule_id, type, at, value, detail) "
                "SELECT id, rule_id, 'ack', ?, value, ? FROM alerts WHERE id = ?",
                (now, f"由 {actor} 认领", alert_id),
            )
        alert = self.get(alert_id)
        if alert is None:
            raise KeyError(alert_id)
        return alert

    def stale_for_rule(self, rule_id: int, alive: Iterable[str]) -> list[Alert]:
        alive_set = set(alive)
        rows = self.db.query_all(
            "SELECT * FROM alerts WHERE rule_id = ? AND state IN ('pending','firing')",
            (rule_id,),
        )
        return [
            _row_to_alert(row) for row in rows if str(row["fingerprint"]) not in alive_set
        ]

    def events(self, alert_id: int) -> list[dict]:
        rows = self.db.query_all(
            "SELECT type, at, value, detail FROM alert_events WHERE alert_id = ? ORDER BY id",
            (alert_id,),
        )
        return [dict(row) for row in rows]

    def recent_events(self, limit: int = 50) -> list[dict]:
        rows = self.db.query_all(
            "SELECT e.type, e.at, e.value, e.detail, e.alert_id, e.rule_id, r.name AS rule_name "
            "FROM alert_events e LEFT JOIN rules r ON r.id = e.rule_id "
            "ORDER BY e.id DESC LIMIT ?",
            (limit,),
        )
        return [dict(row) for row in rows]