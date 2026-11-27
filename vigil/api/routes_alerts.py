"""告警、静默、通知通道、通知队列与审计接口。"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from ..domain import labels as L
from ..runtime import Runtime
from ..storage.notify import ChannelError
from ..storage.silences import SilenceError
from .deps import Principal, get_runtime, read_access, record, write_access
from .models import ChannelIn, SilenceIn

router = APIRouter(prefix="/api/v1", tags=["alerting"])


# ---------------------------------------------------------------- alerts
@router.get("/alerts", summary="告警列表")
def list_alerts(
    state: str | None = Query(None, pattern="^(pending|firing|resolved)$"),
    rule_id: int | None = None,
    limit: int = Query(200, ge=1, le=1000),
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    alerts = runtime.alerts.list(state=state, rule_id=rule_id, limit=limit)
    names = {rule.id: rule.name for rule in runtime.rules_store.list()}
    return {
        "count": len(alerts),
        "summary": runtime.alerts.count_by_state(),
        "alerts": [
            {**alert.as_dict(), "rule_name": names.get(alert.rule_id, "?")} for alert in alerts
        ],
    }


@router.get("/alerts/{alert_id}", summary="告警详情与状态时间线")
def get_alert(
    alert_id: int,
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    alert = runtime.alerts.get(alert_id)
    if alert is None:
        raise HTTPException(status_code=404, detail="告警不存在")
    rule = runtime.rules_store.get(alert.rule_id)
    return {
        "alert": alert.as_dict(),
        "rule": rule.as_dict() if rule else None,
        "events": runtime.alerts.events(alert_id),
    }


@router.post("/alerts/{alert_id}/ack", summary="认领告警（不改变 firing 状态）")
def ack_alert(
    alert_id: int,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    alert = runtime.alerts.get(alert_id)
    if alert is None:
        raise HTTPException(status_code=404, detail="告警不存在")
    updated = runtime.alerts.ack(alert_id, principal.actor, runtime.clock.now_ms())
    record(runtime, principal, "alert.ack", f"alert:{alert_id}", {"labels": dict(alert.labels)})
    return updated.as_dict()


@router.get("/alert_events", summary="最近的告警状态事件")
def alert_events(
    limit: int = Query(50, ge=1, le=500),
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    return {"events": runtime.alerts.recent_events(limit)}


# --------------------------------------------------------------- silences
@router.get("/silences", summary="静默列表")
def list_silences(
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    now = runtime.clock.now_ms()
    return {"silences": [s.as_dict(now) for s in runtime.silences.list()]}


@router.post("/silences", status_code=201, summary="创建静默窗口")
def create_silence(
    payload: SilenceIn,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    now = runtime.clock.now_ms()
    try:
        silence = runtime.silences.create(
            matchers=[m.model_dump() for m in payload.matchers],
            starts_at=payload.starts_at,
            ends_at=payload.ends_at,
            created_by=principal.actor,
            comment=payload.comment,
            now=now,
        )
    except SilenceError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    record(runtime, principal, "silence.create", f"silence:{silence.id}", silence.as_dict(now))
    return silence.as_dict(now)


@router.delete("/silences/{silence_id}", summary="删除静默")
def delete_silence(
    silence_id: int,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    if not runtime.silences.delete(silence_id):
        raise HTTPException(status_code=404, detail="静默不存在")
    record(runtime, principal, "silence.delete", f"silence:{silence_id}")
    return {"deleted": True, "id": silence_id}


# --------------------------------------------------------------- channels
@router.get("/channels", summary="通知通道列表")
def list_channels(
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    return {"channels": [c.as_dict() for c in runtime.notify.list_channels()]}


@router.post("/channels", status_code=201, summary="创建通知通道")
def create_channel(
    payload: ChannelIn,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    try:
        channel = runtime.notify.create_channel(
            name=payload.name,
            kind=payload.kind,
            url=payload.url,
            max_attempts=payload.max_attempts,
            enabled=payload.enabled,
            now=runtime.clock.now_ms(),
        )
    except ChannelError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as exc:  # UNIQUE 冲突
        raise HTTPException(status_code=409, detail=f"通道名已存在: {exc}") from exc
    record(runtime, principal, "channel.create", f"channel:{channel.id}", channel.as_dict())
    return channel.as_dict()


@router.post("/channels/{channel_id}/test", summary="发送测试通知")
def test_channel(
    channel_id: int,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    channel = runtime.notify.get_channel(channel_id)
    if channel is None:
        raise HTTPException(status_code=404, detail="通道不存在")
    now = runtime.clock.now_ms()
    payload = {
        "version": 1,
        "status": "test",
        "title": "Vigil 测试通知",
        "message": "这是一条由控制台触发的测试通知",
        "rule": {"id": 0, "name": "test", "severity": "info", "group": "test"},
        "alert": {"labels": {L.NAME_LABEL: "vigil_test"}, "value": 1.0},
    }
    try:
        if channel.kind == "demo":
            import json

            runtime.notify.record_demo_delivery(
                channel.id, json.dumps(payload, ensure_ascii=False), now
            )
        else:
            runtime.dispatcher.sender(channel.kind, channel.url, payload)
    except Exception as exc:
        return {"ok": False, "error": str(exc)}
    record(runtime, principal, "channel.test", f"channel:{channel_id}")
    return {"ok": True}


@router.delete("/channels/{channel_id}", summary="删除通道")
def delete_channel(
    channel_id: int,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    if not runtime.notify.delete_channel(channel_id):
        raise HTTPException(status_code=404, detail="通道不存在")
    record(runtime, principal, "channel.delete", f"channel:{channel_id}")
    return {"deleted": True, "id": channel_id}


@router.patch("/channels/{channel_id}", summary="启用/停用通道")
def toggle_channel(
    channel_id: int,
    enabled: bool = Query(...),
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    if runtime.notify.get_channel(channel_id) is None:
        raise HTTPException(status_code=404, detail="通道不存在")
    runtime.notify.set_channel_enabled(channel_id, enabled)
    record(runtime, principal, "channel.toggle", f"channel:{channel_id}", {"enabled": enabled})
    return {"id": channel_id, "enabled": enabled}


# ---------------------------------------------------------- notifications
@router.get("/notifications", summary="通知队列")
def list_notifications(
    status: str | None = Query(None),
    limit: int = Query(50, ge=1, le=500),
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    return {
        "stats": runtime.notify.stats(),
        "notifications": runtime.notify.list_notifications(status=status, limit=limit),
        "recent_demo_deliveries": runtime.notify.demo_deliveries(10),
    }


@router.post("/notifications/{notification_id}/replay", summary="重放死信")
def replay_notification(
    notification_id: int,
    principal: Principal = Depends(write_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    ok = runtime.dispatcher.replay(notification_id, runtime.clock.now_ms())
    if not ok:
        raise HTTPException(status_code=409, detail="只有 dead 状态的通知可以重放")
    record(runtime, principal, "notification.replay", f"notification:{notification_id}")
    return {"requeued": True, "id": notification_id}


# ------------------------------------------------------------------ audit
@router.get("/audit", summary="审计日志")
def list_audit(
    limit: int = Query(100, ge=1, le=1000),
    action: str | None = None,
    principal: Principal = Depends(read_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict[str, Any]:
    return {"audit": runtime.audit.list(limit=limit, action=action)}
