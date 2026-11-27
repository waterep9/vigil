"""规则管理与试算。"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from ..domain.query import QuerySyntaxError, parse
from ..runtime import Runtime
from ..storage.rules import RuleError
from .deps import Principal, get_runtime, read_access, record, write_access
from .models import RuleIn, RulePatch, ValidateIn

router = APIRouter(prefix="/api/v1", tags=["rules"])


def _validate_expression(expression: str) -> None:
    try:
        parse(expression)
    except QuerySyntaxError as exc:
        raise HTTPException(status_code=422, detail=f"表达式非法: {exc}") from exc


@router.get("/rules", summary="规则列表")
def list_rules(
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    rules = runtime.rules_store.list()
    alerts = runtime.alerts.list(limit=1000)
    firing = {a.rule_id for a in alerts if a.state == "firing"}
    pending = {a.rule_id for a in alerts if a.state == "pending"}
    return {
        "count": len(rules),
        "rules": [
            {
                **rule.as_dict(),
                "firing": rule.id in firing,
                "pending": rule.id in pending,
            }
            for rule in rules
        ],
    }


@router.post("/rules", status_code=201, summary="创建规则")
def create_rule(
    payload: RuleIn,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    _validate_expression(payload.expression)
    if runtime.rules_store.get_by_name(payload.name):
        raise HTTPException(status_code=409, detail=f"规则名 {payload.name} 已存在")
    try:
        rule = runtime.rules_store.create(
            name=payload.name,
            expression=payload.expression,
            for_ms=payload.for_ms,
            severity=payload.severity,
            group_name=payload.group,
            summary=payload.summary,
            description=payload.description,
            enabled=payload.enabled,
            now=runtime.clock.now_ms(),
        )
    except RuleError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    record(runtime, principal, "rule.create", f"rule:{rule.id}", rule.as_dict())
    return rule.as_dict()


@router.get("/rules/{rule_id}", summary="规则详情")
def get_rule(
    rule_id: int,
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    rule = runtime.rules_store.get(rule_id)
    if rule is None:
        raise HTTPException(status_code=404, detail="规则不存在")
    return {**rule.as_dict(), "alerts": [a.as_dict() for a in runtime.alerts.list(rule_id=rule_id)]}


@router.put("/rules/{rule_id}", summary="更新规则（版本自增）")
def update_rule(
    rule_id: int,
    payload: RulePatch,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    if payload.expression is not None:
        _validate_expression(payload.expression)
    patch = payload.model_dump(exclude_none=True)
    try:
        rule = runtime.rules_store.update(rule_id, patch, runtime.clock.now_ms())
    except RuleError as exc:
        raise HTTPException(status_code=404 if "不存在" in str(exc) else 422, detail=str(exc)) from exc
    record(runtime, principal, "rule.update", f"rule:{rule_id}", patch)
    return rule.as_dict()


@router.delete("/rules/{rule_id}", summary="删除规则")
def delete_rule(
    rule_id: int,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    if not runtime.rules_store.delete(rule_id):
        raise HTTPException(status_code=404, detail="规则不存在")
    record(runtime, principal, "rule.delete", f"rule:{rule_id}")
    return {"deleted": True, "id": rule_id}


@router.post("/rules/preview", summary="试算表达式，不改变告警状态")
def preview(
    payload: ValidateIn,
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    _validate_expression(payload.expression)
    now = runtime.clock.now_ms()
    try:
        samples = runtime.query.instant_vector(payload.expression, now)
    except Exception as exc:  # 查询期错误统一转 422
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {
        "hits": len(samples),
        "series": [
            {"labels": dict(s.labels), "value": s.value} for s in samples
        ],
        "at": now,
    }


@router.post("/rules/{rule_id}/dryrun", summary="按规则当前表达式试算")
def dryrun(
    rule_id: int,
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    rule = runtime.rules_store.get(rule_id)
    if rule is None:
        raise HTTPException(status_code=404, detail="规则不存在")
    now = runtime.clock.now_ms()
    samples = runtime.query.instant_vector(rule.expression, now)
    matching = runtime.alerts.list(rule_id=rule_id)
    return {
        "rule": rule.as_dict(),
        "would_fire": len(samples),
        "series": [{"labels": dict(s.labels), "value": s.value} for s in samples],
        "current_alerts": [a.state for a in matching],
    }


@router.get("/rules/{rule_id}/alerts", summary="规则下告警")
def rule_alerts(
    rule_id: int,
    state: str | None = Query(None),
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    alerts = runtime.alerts.list(rule_id=rule_id, state=state, limit=500)
    return {"count": len(alerts), "alerts": [a.as_dict() for a in alerts]}
