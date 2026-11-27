"""请求/响应模型与时间解析工具。"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field

_DUR_RE = re.compile(r"^(\d+)(ms|s|m|h|d)$")
_UNIT = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}


def parse_time(value: str | int | None, *, default: int | None = None) -> int:
    """时间参数：毫秒整数 / 相对时长（-5m, now, now-1h） / ISO8601。"""
    if value is None or value == "":
        if default is None:
            raise ValueError("缺少时间参数")
        return default
    if isinstance(value, int):
        return value
    text = value.strip()
    now = int(datetime.now(tz=timezone.utc).timestamp() * 1000)
    if text in {"now", "0"}:
        return now

    if text.startswith("now-") or text.startswith("-"):
        body = text[4:] if text.startswith("now-") else text[1:]
        m = _DUR_RE.match(body)
        if m:
            return now - int(m.group(1)) * _UNIT[m.group(2)]
        raise ValueError(f"非法相对时间 {value!r}")

    if text.isdigit():
        return int(text)

    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"非法时间 {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def parse_step(value: str | int | None) -> int:
    if value is None or value == "":
        raise ValueError("缺少 step 参数")
    if isinstance(value, int):
        step = value
    else:
        text = str(value).strip()
        m = _DUR_RE.match(text)
        step = int(m.group(1)) * _UNIT[m.group(2)] if m else int(text)
    if step < 1000:
        raise ValueError("step 不能小于 1s")
    return step


class IngestRequest(BaseModel):
    batch_id: str | None = Field(default=None, max_length=128)
    samples: list[dict[str, Any]]


class RuleIn(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    expression: str = Field(min_length=1, max_length=2048)
    for_ms: int = Field(default=0, ge=0, le=86_400_000)
    severity: str = "warning"
    group: str = "default"
    summary: str = ""
    description: str = ""
    enabled: bool = True


class RulePatch(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128)
    expression: str | None = Field(default=None, min_length=1, max_length=2048)
    for_ms: int | None = Field(default=None, ge=0, le=86_400_000)
    severity: str | None = None
    group: str | None = None
    summary: str | None = None
    description: str | None = None
    enabled: bool | None = None


class MatcherIn(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    op: str = "="
    value: str


class SilenceIn(BaseModel):
    matchers: list[MatcherIn] = Field(min_length=1)
    starts_at: int
    ends_at: int
    comment: str = ""


class ChannelIn(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    kind: str = "demo"
    url: str = ""
    max_attempts: int = Field(default=5, ge=1, le=20)
    enabled: bool = True


class ValidateIn(BaseModel):
    expression: str


class AckIn(BaseModel):
    comment: str = ""
