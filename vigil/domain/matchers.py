"""标签匹配器：``=`` / ``!=`` / ``=~`` / ``!~``，语义对齐 Prometheus。

缺失标签按空串处理：因此 ``env!="prod"`` 会命中没有 env 标签的序列，
而 ``env=~".+"`` 不会。正则一律做全匹配（``fullmatch``），避免用 ``re.match``
时 ``api`` 意外匹配到 ``api-gateway`` 这类前缀歧义。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Iterable

from .labels import Labels


class InvalidMatcher(ValueError):
    pass


@lru_cache(maxsize=2048)
def _compile(pattern: str) -> re.Pattern[str]:
    try:
        return re.compile(pattern)
    except re.error as exc:
        raise InvalidMatcher(f"非法正则 {pattern!r}: {exc}") from exc


@dataclass(frozen=True)
class Matcher:
    name: str
    op: str
    value: str
    regex: re.Pattern[str] | None = field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        if self.op not in {"=", "!=", "=~", "!~"}:
            raise InvalidMatcher(f"不支持的匹配运算符 {self.op!r}")
        if self.op in {"=~", "!~"}:
            object.__setattr__(self, "regex", _compile(self.value))

    def match_value(self, candidate: str) -> bool:
        if self.op == "=":
            return candidate == self.value
        if self.op == "!=":
            return candidate != self.value
        matched = bool(self.regex.fullmatch(candidate)) if self.regex else False
        return matched if self.op == "=~" else not matched

    def match(self, labels: Labels) -> bool:
        for name, value in labels:
            if name == self.name:
                return self.match_value(value)
        return self.match_value("")

    def describe(self) -> str:
        return f'{self.name}{self.op}"{self.value}"'


def match_labels(labels: Labels, matchers: Iterable[Matcher]) -> bool:
    return all(m.match(labels) for m in matchers)
