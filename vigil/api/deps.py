"""认证与授权。

四种角色，能力是包含关系上的四个点而不是矩阵：

* ``admin``：全部（含手动封存、演示数据重置）；
* ``operator``：读 + 改（规则、静默、通道、告警认领）；
* ``viewer``：只读；
* ``agent``：只能写入样本（采集端），连查询都不给，避免采集凭证泄露导致数据外泄。

token 通过 ``X-API-Token`` 或 ``Authorization: Bearer`` 传入。比对用常量时间比较，
防止通过响应时间试探 token。
"""

from __future__ import annotations

import hmac
from dataclasses import dataclass

from fastapi import Depends, HTTPException, Request, status

from ..config import scopes_for
from ..runtime import Runtime


@dataclass(frozen=True)
class Principal:
    actor: str
    role: str

    def has(self, scope: str) -> bool:
        return scope in scopes_for(self.role)


def get_runtime(request: Request) -> Runtime:
    runtime = getattr(request.app.state, "runtime", None)
    if runtime is None:  # pragma: no cover - 装配错误
        raise HTTPException(status_code=500, detail="运行时未初始化")
    return runtime


def _extract_token(request: Request) -> str | None:
    token = request.headers.get("x-api-token")
    if token:
        return token.strip()
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return None


def current_principal(
    request: Request, runtime: Runtime = Depends(get_runtime)
) -> Principal:
    token = _extract_token(request)
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="缺少访问令牌（X-API-Token 或 Authorization: Bearer）",
            headers={"WWW-Authenticate": "Bearer"},
        )
    for candidate in runtime.settings.tokens:
        if hmac.compare_digest(candidate.value, token):
            return Principal(actor=candidate.actor, role=candidate.role)
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="令牌无效")


def require(scope: str):
    def dependency(principal: Principal = Depends(current_principal)) -> Principal:
        if not principal.has(scope):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"角色 {principal.role} 缺少 {scope} 权限",
            )
        return principal

    return dependency


read_access = require("read")
write_access = require("write")
ingest_access = require("ingest")
admin_access = require("admin")


def record(runtime: Runtime, principal: Principal, action: str, target: str, detail: dict | None = None) -> None:
    runtime.audit.log(
        actor=principal.actor,
        role=principal.role,
        action=action,
        target=target,
        detail=detail,
        now=runtime.clock.now_ms(),
    )
