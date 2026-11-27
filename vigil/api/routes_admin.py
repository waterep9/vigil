"""运维接口：总览、自监控、健康检查、手动封存、演示数据、demo webhook 落点。"""

from __future__ import annotations

import json
from typing import Any

from fastapi import APIRouter, Body, Depends, HTTPException, Request
from fastapi.responses import PlainTextResponse

from .. import demo
from ..runtime import Runtime
from .deps import Principal, admin_access, get_runtime, read_access, record

router = APIRouter(prefix="/api/v1", tags=["admin"])


@router.get("/healthz", summary="存活探针")
def healthz(runtime: Runtime = Depends(get_runtime)) -> dict[str, Any]:
    return {"status": "ok", "now": runtime.clock.now_ms()}


@router.get("/readyz", summary="就绪探针（检查数据库可写）")
def readyz(runtime: Runtime = Depends(get_runtime)) -> dict[str, Any]:
    try:
        runtime.series.count()
        runtime.db.get_meta("ready_check")
    except Exception as exc:  # pragma: no cover - 只有磁盘故障才会走到
        raise HTTPException(status_code=503, detail=f"数据库不可用: {exc}") from exc
    return {"status": "ready"}


@router.get("/overview", summary="控制台总览")
def overview(
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    return runtime.overview()


@router.get("/self/stats", summary="自身指标（JSON）")
def self_stats(
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    return runtime.self_metrics()


@router.get("/self/metrics", summary="自身指标（Prometheus 文本格式）", response_class=PlainTextResponse)
def self_metrics(
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> PlainTextResponse:
    return PlainTextResponse(runtime.self_metrics_text())


@router.post("/admin/compact", summary="手动触发封存与清理")
def compact(
    principal: Principal = Depends(admin_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    report = runtime.tick_compact()
    record(runtime, principal, "admin.compact", "storage", report)
    return report


@router.post("/admin/evaluate", summary="立即执行一轮规则评估")
def evaluate_now(
    principal: Principal = Depends(admin_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    outcomes = runtime.tick_evaluate()
    record(runtime, principal, "admin.evaluate", "rules", {"rules": len(outcomes)})
    return {"evaluations": outcomes}


@router.post("/admin/bootstrap", summary="灌入演示数据（幂等）")
def bootstrap(
    principal: Principal = Depends(admin_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    result = demo.seed(runtime, runtime.clock.now_ms())
    record(runtime, principal, "admin.bootstrap", "demo", {"samples": result["ingested_samples"]})
    return result


@router.post("/_demo/receiver", summary="demo webhook 接收端（仅本地演示）")
async def demo_receiver(
    request: Request,
    payload: dict[str, Any] = Body(...),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    if not runtime.settings.demo_channel_enabled:
        raise HTTPException(status_code=404, detail="demo 接收端已关闭")
    runtime.notify.record_demo_delivery(
        0, json.dumps(payload, ensure_ascii=False), runtime.clock.now_ms()
    )
    return {"received": True}
