"""查询接口：instant / range / series / labels / rollup / 表达式校验。"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from ..domain.matchers import Matcher
from ..domain.query import QuerySyntaxError, Selector, parse
from ..engine.evaluator import QueryError
from ..runtime import Runtime
from .deps import Principal, get_runtime, read_access, write_access
from .models import ValidateIn, parse_step, parse_time

router = APIRouter(prefix="/api/v1", tags=["query"])


def _handle_query_error(exc: Exception) -> HTTPException:
    status = getattr(exc, "status", 422)
    return HTTPException(status_code=status, detail=str(exc))


def selector_from_match(text: str) -> tuple[str | None, list[Matcher]]:
    """把 ``metric{a="b"}`` 解析成 (metric, matchers)，拒绝区间/函数形态。"""
    try:
        node = parse(text)
    except QuerySyntaxError as exc:
        raise HTTPException(status_code=400, detail=f"match[] 解析失败: {exc}") from exc
    if not isinstance(node, Selector) or node.range_ms is not None:
        raise HTTPException(status_code=400, detail="match[] 只接受裸选择器，如 http_requests_total{service=\"api\"}")
    return node.metric, node.matchers


@router.get("/query", summary="即时查询（单个时间点）")
def query_instant(
    query: str = Query(..., description="PromQL 子集表达式"),
    time: str | None = Query(None, description="毫秒时间戳 / ISO8601 / now-5m"),
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    at = parse_time(time, default=runtime.clock.now_ms())
    try:
        return runtime.query.instant(query, at)
    except QueryError as exc:
        raise _handle_query_error(exc) from exc


@router.get("/query_range", summary="区间查询")
def query_range(
    query: str = Query(...),
    start: str = Query(...),
    end: str = Query(...),
    step: str = Query("60s"),
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    try:
        start_ms = parse_time(start)
        end_ms = parse_time(end, default=runtime.clock.now_ms())
        step_ms = parse_step(step)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if (end_ms - start_ms) / step_ms > 20_000:
        raise HTTPException(status_code=422, detail="采样点过多，请增大 step")
    try:
        return runtime.query.query_range(query, start_ms, end_ms, step_ms)
    except QueryError as exc:
        raise _handle_query_error(exc) from exc


@router.get("/query_rollup", summary="下采样查询（仅已封存区间）")
def query_rollup(
    metric: str = Query(...),
    start: str = Query(...),
    end: str = Query(...),
    step: int = Query(300_000, description="300000 或 3600000"),
    match: list[str] = Query(default_factory=list, alias="match[]"),
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    matchers: list[Matcher] = []
    try:
        for item in match:
            _, extra = selector_from_match(item)
            matchers.extend(extra)
        start_ms = parse_time(start)
        end_ms = parse_time(end)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    try:
        return runtime.query.rollup_query(metric, matchers, start_ms, end_ms, step)
    except QueryError as exc:
        raise _handle_query_error(exc) from exc


@router.get("/series", summary="按选择器列出序列")
def list_series(
    match: list[str] = Query(default_factory=list, alias="match[]"),
    start: str | None = None,
    end: str | None = None,
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    if not match:
        raise HTTPException(status_code=400, detail="至少提供一个 match[] 参数")
    metric: str | None = None
    matchers: list[Matcher] = []
    for item in match:
        m, extra = selector_from_match(item)
        metric = metric or m
        matchers.extend(extra)
    labels = runtime.query.series(matchers, metric)
    return {"count": len(labels), "series": [dict(item) for item in labels]}


@router.get("/labels", summary="列出标签名")
def list_labels(
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    return {"labels": ["__name__", *runtime.series.label_names()]}


@router.get("/label/{name}/values", summary="列出标签值")
def label_values(
    name: str,
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    if name == "__name__":
        return {"values": runtime.series.metric_names()}
    return {"values": runtime.series.label_values(name)}


@router.post("/query/validate", summary="校验表达式语法")
def validate(
    payload: ValidateIn,
    principal: Principal = Depends(write_access),
) -> dict[str, Any]:
    try:
        node = parse(payload.expression)
    except QuerySyntaxError as exc:
        return {"valid": False, "error": str(exc)}
    return {"valid": True, "type": type(node).__name__}
