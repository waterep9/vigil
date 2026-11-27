"""uvicorn 工厂入口：``uvicorn vigil.main:create_app --factory``。"""

from __future__ import annotations

from .api.app import create_app

__all__ = ["create_app"]
