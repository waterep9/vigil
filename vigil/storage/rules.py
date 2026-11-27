"""告警规则仓库。

规则是"一份可版本化的表达式 + 持续时间 + 严重级别"。``version`` 在每次更新时自增，
用于审计和排查"某次误报是哪版规则产生的"。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .db import Database

SEVERITIES = {"critical", "warning", "info"}


class RuleError(ValueError):
    pass


@dataclass(frozen=True)
class Rule:
    id: int
    name: str
    expression: str
    for_ms: int
    severity: str
    group_name: str
    summary: str
    description: str
    enabled: bool
    version: int
    last_eval_at: int | None
    last_error: str | None
    eval_ms: float | None
    created_at: int
    updated_at: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "expression": self.expression,
            "for_ms": self.for_ms,
            "severity": self.severity,
            "group": self.group_name,
            "summary": self.summary,
            "description": self.description,
            "enabled": self.enabled,
            "version": self.version,
            "last_eval_at": self.last_eval_at,
            "last_error": self.last_error,
            "eval_ms": self.eval_ms,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


def _row_to_rule(row) -> Rule:
    return Rule(
        id=int(row["id"]),
        name=str(row["name"]),
        expression=str(row["expression"]),
        for_ms=int(row["for_ms"]),
        severity=str(row["severity"]),
        group_name=str(row["group_name"]),
        summary=str(row["summary"]),
        description=str(row["description"]),
        enabled=bool(row["enabled"]),
        version=int(row["version"]),
        last_eval_at=row["last_eval_at"],
        last_error=row["last_error"],
        eval_ms=row["eval_ms"],
        created_at=int(row["created_at"]),
        updated_at=int(row["updated_at"]),
    )


class RuleStore:
    def __init__(self, db: Database):
        self.db = db

    def create(
        self,
        *,
        name: str,
        expression: str,
        for_ms: int,
        severity: str,
        group_name: str,
        summary: str,
        description: str,
        enabled: bool,
        now: int,
    ) -> Rule:
        if severity not in SEVERITIES:
            raise RuleError(f"severity 必须是 {sorted(SEVERITIES)} 之一")
        if for_ms < 0:
            raise RuleError("for_ms 不能为负")
        with self.db.tx() as conn:
            cur = conn.execute(
                "INSERT INTO rules(name, expression, for_ms, severity, group_name, summary, "
                "description, enabled, version, created_at, updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,1,?,?)",
                (
                    name,
                    expression,
                    for_ms,
                    severity,
                    group_name,
                    summary,
                    description,
                    1 if enabled else 0,
                    now,
                    now,
                ),
            )
            rule_id = int(cur.lastrowid)
        rule = self.get(rule_id)
        assert rule is not None
        return rule

    def get(self, rule_id: int) -> Rule | None:
        row = self.db.query_one("SELECT * FROM rules WHERE id = ?", (rule_id,))
        return _row_to_rule(row) if row else None

    def get_by_name(self, name: str) -> Rule | None:
        row = self.db.query_one("SELECT * FROM rules WHERE name = ?", (name,))
        return _row_to_rule(row) if row else None

    def list(self, *, enabled_only: bool = False) -> list[Rule]:
        sql = "SELECT * FROM rules"
        if enabled_only:
            sql += " WHERE enabled = 1"
        sql += " ORDER BY id"
        return [_row_to_rule(row) for row in self.db.query_all(sql)]

    def update(self, rule_id: int, patch: dict, now: int) -> Rule:
        current = self.get(rule_id)
        if current is None:
            raise RuleError(f"规则 {rule_id} 不存在")
        merged = {
            "expression": patch.get("expression", current.expression),
            "for_ms": int(patch.get("for_ms", current.for_ms)),
            "severity": patch.get("severity", current.severity),
            "group_name": patch.get("group", current.group_name),
            "summary": patch.get("summary", current.summary),
            "description": patch.get("description", current.description),
            "enabled": bool(patch.get("enabled", current.enabled)),
            "name": patch.get("name", current.name),
        }
        if merged["severity"] not in SEVERITIES:
            raise RuleError(f"severity 必须是 {sorted(SEVERITIES)} 之一")
        if merged["for_ms"] < 0:
            raise RuleError("for_ms 不能为负")
        with self.db.tx() as conn:
            conn.execute(
                "UPDATE rules SET name=?, expression=?, for_ms=?, severity=?, group_name=?, "
                "summary=?, description=?, enabled=?, version = version + 1, updated_at=? "
                "WHERE id=?",
                (
                    merged["name"],
                    merged["expression"],
                    merged["for_ms"],
                    merged["severity"],
                    merged["group_name"],
                    merged["summary"],
                    merged["description"],
                    1 if merged["enabled"] else 0,
                    now,
                    rule_id,
                ),
            )
        updated = self.get(rule_id)
        assert updated is not None
        return updated

    def delete(self, rule_id: int) -> bool:
        with self.db.tx() as conn:
            cur = conn.execute("DELETE FROM rules WHERE id = ?", (rule_id,))
        return cur.rowcount > 0

    def record_eval(self, rule_id: int, *, at: int, error: str | None, eval_ms: float) -> None:
        self.db.execute(
            "UPDATE rules SET last_eval_at = ?, last_error = ?, eval_ms = ? WHERE id = ?",
            (at, error, round(eval_ms, 2), rule_id),
        )
