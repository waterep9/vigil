"""FastAPI 装配。

约定：
* 运行时对象挂在 ``app.state.runtime``，测试可以直接替换时钟/通知发送器；
* 后台 worker 是否启动由 ``VIGIL_WORKER_ENABLED`` 控制，单测里关掉、手动 tick；
* 所有路由前缀都是 ``/api/v1``，控制台是纯静态单页，不做服务端渲染。
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .. import __version__
from . import routes_admin, routes_alerts, routes_ingest, routes_query, routes_rules
from .deps import get_runtime
from ..config import Settings
from ..runtime import Runtime

WEB_DIR = Path(__file__).resolve().parent.parent / "web"
log = logging.getLogger("vigil")


def create_app(
    settings: Settings | None = None,
    *,
    clock=None,
    sender=None,
) -> FastAPI:
    runtime = Runtime(settings, clock=clock, sender=sender)
    settings = runtime.settings

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        runtime.start()
        log.info("Vigil 启动：db=%s", settings.db_path)
        try:
            yield
        finally:
            runtime.close()

    app = FastAPI(
        title="Vigil 指标与告警平台",
        version=__version__,
        description=(
            "轻量可观测性后端：指标写入、PromQL 子集查询、规则评估、"
            "告警状态机与通知投递。"
        ),
        lifespan=lifespan,
    )
    app.state.runtime = runtime

    for module in (routes_ingest, routes_query, routes_rules, routes_alerts, routes_admin):
        app.include_router(module.router)

    @app.middleware("http")
    async def timing(request: Request, call_next):
        started = time.perf_counter()
        response = await call_next(request)
        elapsed = (time.perf_counter() - started) * 1000
        response.headers["X-Response-Time-Ms"] = f"{elapsed:.1f}"
        response.headers["X-Vigil-Version"] = __version__
        if request.url.path != "/favicon.ico":
            runtime.counters.inc("http_requests_total")
        return response

    @app.exception_handler(Exception)
    async def unhandled(request: Request, exc: Exception):  # pragma: no cover
        log.exception("未处理异常 path=%s", request.url.path)
        return JSONResponse(status_code=500, content={"detail": "服务器内部错误"})

    if WEB_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(WEB_DIR)), name="static")

        @app.get("/", include_in_schema=False)
        def index() -> FileResponse:
            return FileResponse(WEB_DIR / "index.html")

        @app.get("/favicon.ico", include_in_schema=False)
        def favicon() -> FileResponse:
            return FileResponse(WEB_DIR / "favicon.svg")

    @app.get("/api/v1/whoami", tags=["admin"], summary="查看当前令牌身份")
    def whoami(request: Request) -> dict:
        from .deps import current_principal

        principal = current_principal(request, runtime)
        return {"actor": principal.actor, "role": principal.role}

    return app


def runtime_of(app: FastAPI) -> Runtime:
    return app.state.runtime


__all__ = ["create_app", "runtime_of", "get_runtime"]
