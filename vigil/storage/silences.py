"""静默（silence）管理：在维护窗口内抑制通知，但不影响告警状态。

与"直接关掉规则"相比，静默的粒度是标签匹配，而且有明确的开始/结束时间，
适合发布窗口、机房割接这类场景。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Iterable

from ..domain import labels as L
from ..domain.matchers import InvalidMatcher, Matcher
from .db import Database


@dataclass(frozen=True)
class Silence:
    id: int
    matchers: tuple[Matcher, ...]
    starts_at: int
    ends_at: int
    created_by: str
    comment: str
    created_at: int

    def active(self, now: int) -> bool:
        return self.starts_at <= now < self.ends_at

    def matches(self, labels: L.Labels) -> bool:
        return all(m.match(labels) for m in self.matchers)

    def as_dict(self, now: int | None = None) -> dict[str, Any]:
        data = {
            "id": self.id,
            "matchers": [m.describe() for m in self.matchers],
            "starts_at": self.starts_at,
            "ends_at": self.ends_at,
            "created_by": self.created_by,
            "comment": self.comment,
            "created_at": self.created_at,
        }
        if now is not None:
            data["active"] = self.active(now)
        return data


class SilenceError(ValueError):
    pass


class SilenceStore:
    def __init__(self, db: Database):
        self.db = db

    def create(
        self,
        *,
        matchers: Iterable[dict],
        starts_at: int,
        ends_at: int,
        created_by: str,
        comment: str,
        now: int,
    ) -> Silence:
        parsed: list[Matcher] = []
        for item in matchers:
            try:
                parsed.append(
                    Matcher(
                        name=str(item["name"]),
                        op=str(item.get("op", "=")),
                        value=str(item["value"]),
                    )
                )
            except (KeyError, InvalidMatcher) as exc:
                raise SilenceError(f"非法匹配器 {item!r}: {exc}") from exc
        if not parsed:
            raise SilenceError("静默至少需要一个匹配器，否则会屏蔽全部告警")
        if ends_at <= starts_at:
            raise SilenceError("ends_at 必须晚于 starts_at")
        payload = [{"name": m.name, "op": m.op, "value": m.value} for m in parsed]
        with self.db.tx() as conn:
            cur = conn.execute(
                "INSERT INTO silences(matchers, starts_at, ends_at, created_by, comment, "
                "created_at) VALUES(?,?,?,?,?,?)",
                (
                    json.dumps(payload, ensure_ascii=False),
                    starts_at,
                    ends_at,
                    created_by,
                    comment,
                    now,
                ),
            )
            silence_id = int(cur.lastrowid)
        silence = self.get(silence_id)
        assert silence is not None
        return silence

    def get(self, silence_id: int) -> Silence | None:
        row = self.db.query_one("SELECT * FROM silences WHERE id = ?", (silence_id,))
        return self._row(row) if row else None

    def list(self) -> list[Silence]:
        return [self._row(row) for row in self.db.query_all("SELECT * FROM silences ORDER BY id DESC")]

    def delete(self, silence_id: int) -> bool:
        with self.db.tx() as conn:
            cur = conn.execute("DELETE FROM silences WHERE id = ?", (silence_id,))
        return cur.rowcount > 0

    def active(self, now: int) -> list[Silence]:
        return [s for s in self.list() if s.active(now)]

    def matching(self, labels: L.Labels, now: int) -> Silence | None:
        for silence in self.active(now):
            if silence.matches(labels):
                return silence
        return None

    @staticmethod
    def _row(row) -> Silence:
        matchers = tuple(
            Matcher(name=str(item["name"]), op=str(item.get("op", "=")), value=str(item["value"]))
            for item in json.loads(row["matchers"])
        )
        return Silence(
            id=int(row["id"]),
            matchers=matchers,
            starts_at=int(row["starts_at"]),
            ends_at=int(row["ends_at"]),
            created_by=str(row["created_by"]),
            comment=str(row["comment"]),
            created_at=int(row["created_at"]),
        )
