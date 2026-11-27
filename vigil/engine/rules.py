"""规则评估与告警状态机。

状态机（每条 (rule, labels) 一个实例）：

    inactive --首次命中--> pending --满足 for_ms--> firing --条件消失--> resolved
        ^                     |                                        |
        |                     +----------- 条件消失 -------------------+--> resolved
        +------------------- 再次命中（reactivate）<--------------------+

设计取舍
--------
* **presence = 命中**：表达式本身带阈值（``... > 5``），命中就是"结果里存在该序列"。
  这样不必为每个序列再解释一次阈值语义，也让"序列消失"等价于"恢复"。
* **for 持续时间以 active_at 为基准**：进程重启不会丢计时（active_at 落库），
  但对评估间隙不敏感——如果两轮评估之间条件短暂消失又出现，会因为实例已被
  resolved 而重新计时。这是有意为之：宁可多一次 pending，也不要少一次 firing。
* **恢复通知只在 fired 过之后发**：pending 直接消失不产生噪音。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from ..config import Settings
from ..domain import labels as L
from ..domain.query import QuerySyntaxError, parse
from ..storage.alerts import Alert, AlertStore
from ..storage.notify import NotifyStore
from ..storage.rules import Rule, RuleStore
from ..storage.silences import SilenceStore
from .evaluator import QueryEngine
from .stats import Counters


@dataclass
class RuleEval:
    rule_id: int
    name: str
    series: int = 0
    transitions: list[dict[str, Any]] = field(default_factory=list)
    notifications: int = 0
    error: str | None = None
    eval_ms: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "name": self.name,
            "series": self.series,
            "transitions": self.transitions,
            "notifications": self.notifications,
            "error": self.error,
            "eval_ms": round(self.eval_ms, 2),
        }


class RuleEvaluator:
    def __init__(
        self,
        *,
        rules: RuleStore,
        alerts: AlertStore,
        notify: NotifyStore,
        silences: SilenceStore,
        query: QueryEngine,
        settings: Settings,
        counters: Counters,
    ):
        self.rules = rules
        self.alerts = alerts
        self.notify = notify
        self.silences = silences
        self.query = query
        self.settings = settings
        self.counters = counters

    # ------------------------------------------------------------------ public
    def evaluate_all(self, now: int) -> list[RuleEval]:
        results: list[RuleEval] = []
        for rule in self.rules.list(enabled_only=True):
            results.append(self.evaluate(rule, now))
        return results

    def evaluate(self, rule: Rule, now: int) -> RuleEval:
        outcome = RuleEval(rule_id=rule.id, name=rule.name)
        started = time.perf_counter()
        try:
            try:
                parse(rule.expression)
            except QuerySyntaxError as exc:
                raise ValueError(f"表达式非法: {exc}") from exc

            samples = self.query.instant_vector(rule.expression, now)
            outcome.series = len(samples)
            alive: set[str] = set()

            for sample in samples:
                fp = L.fingerprint(sample.labels)
                alive.add(fp)
                self._apply(rule, sample.labels, sample.value, fp, now, outcome)

            for stale in self.alerts.stale_for_rule(rule.id, alive):
                self._resolve(rule, stale, now, outcome)

            error = None
        except Exception as exc:  # 单条规则失败不能中断整轮
            error = str(exc)[:500]
            outcome.error = error

        outcome.eval_ms = (time.perf_counter() - started) * 1000
        self.rules.record_eval(rule.id, at=now, error=outcome.error, eval_ms=outcome.eval_ms)
        self.counters.inc("rule_eval_total")
        if outcome.error:
            self.counters.inc("rule_eval_errors_total")
        return outcome

    # ----------------------------------------------------------------- internals
    def _apply(
        self,
        rule: Rule,
        labels: L.Labels,
        value: float,
        fingerprint: str,
        now: int,
        outcome: RuleEval,
    ) -> None:
        existing = self.alerts.find(rule.id, fingerprint)

        if existing is None:
            alert = self.alerts.open(rule.id, labels, value, now)
            outcome.transitions.append({"fingerprint": fingerprint, "to": "pending"})
            if rule.for_ms == 0:
                alert = self._fire(rule, alert, value, now, outcome)
            return

        if existing.state == "pending":
            held = now - existing.active_at
            if held >= rule.for_ms:
                self._fire(rule, existing, value, now, outcome)
            else:
                self.alerts.touch(existing.id, value, now)
            return

        if existing.state == "firing":
            self.alerts.touch(existing.id, value, now)
            return

        # resolved 后再次命中
        alert = self.alerts.reactivate(existing, value=value, now=now)
        outcome.transitions.append({"fingerprint": fingerprint, "to": "pending", "reason": "rearm"})
        if rule.for_ms == 0:
            self._fire(rule, alert, value, now, outcome)

    def _fire(self, rule: Rule, alert: Alert, value: float, now: int, outcome: RuleEval) -> Alert:
        fired = self.alerts.transition(
            alert, state="firing", now=now, value=value, detail=f"持续满足 {rule.for_ms}ms"
        )
        outcome.transitions.append({"fingerprint": fired.fingerprint, "to": "firing"})
        self.counters.inc("alerts_fired_total")
        outcome.notifications += self._enqueue(rule, fired, "firing", now)
        return fired

    def _resolve(self, rule: Rule, alert: Alert, now: int, outcome: RuleEval) -> None:
        was_firing = alert.state == "firing"
        resolved = self.alerts.transition(
            alert, state="resolved", now=now, detail="条件不再命中"
        )
        outcome.transitions.append({"fingerprint": resolved.fingerprint, "to": "resolved"})
        if was_firing:
            self.counters.inc("alerts_resolved_total")
            outcome.notifications += self._enqueue(rule, resolved, "resolved", now)

    def _enqueue(self, rule: Rule, alert: Alert, state: str, now: int) -> int:
        channels = self.notify.list_channels(enabled_only=True)
        if not channels:
            return 0
        silence = self.silences.matching(alert.labels, now)
        payload = self._payload(rule, alert, state)
        dedup = f"alert{alert.id}:{state}:{alert.fired_at or alert.resolved_at}:c"
        enqueued = 0
        for channel in channels:
            inserted = self.notify.enqueue(
                dedup_key=f"{dedup}{channel.id}",
                alert_id=alert.id,
                rule_id=rule.id,
                channel=channel,
                state=state,
                payload=payload,
                now=now,
                suppressed=f"silence:{silence.id}" if silence else None,
            )
            if inserted:
                enqueued += 1
        if enqueued:
            self.alerts.bump_notify(alert.id, enqueued)
            self.counters.inc("notifications_enqueued_total", enqueued)
            if silence:
                self.counters.inc("notifications_suppressed_total", enqueued)
        return enqueued

    @staticmethod
    def _payload(rule: Rule, alert: Alert, state: str) -> dict[str, Any]:
        title = rule.summary or f"{rule.name} {state}"
        return {
            "version": 1,
            "status": state,
            "title": title,
            "message": f'[{rule.severity}] {title} | {L.describe(alert.labels)} = {alert.value}',
            "rule": {
                "id": rule.id,
                "name": rule.name,
                "severity": rule.severity,
                "group": rule.group_name,
                "expression": rule.expression,
                "for_ms": rule.for_ms,
                "summary": rule.summary,
                "description": rule.description,
                "version": rule.version,
            },
            "alert": {
                "id": alert.id,
                "fingerprint": alert.fingerprint,
                "labels": dict(alert.labels),
                "metric": L.metric_name(alert.labels),
                "value": alert.value,
                "active_at": alert.active_at,
                "fired_at": alert.fired_at,
                "resolved_at": alert.resolved_at,
            },
        }
