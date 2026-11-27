"""标签模型：时序的唯一身份由「指标名 + 标签集合」决定。

设计要点
--------
* 标签集合用「按名字排序的 tuple」表示，天然可哈希、可比较，避免 dict 顺序问题；
* 指纹（fingerprint）用 sha1(label_key) 的前 16 位十六进制，作为告警去重与索引键；
* 保留 ``__name__`` 作为指标名标签（与 Prometheus 数据模型一致），聚合时自动丢弃。
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Mapping

METRIC_NAME_RE = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
LABEL_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

NAME_LABEL = "__name__"
MAX_LABELS = 32
MAX_LABEL_VALUE_LEN = 512

Labels = tuple[tuple[str, str], ...]


class InvalidLabels(ValueError):
    pass


def make_labels(metric: str, labels: Mapping[str, str] | None = None) -> Labels:
    """构造规范化标签集合，非法输入直接拒绝（不静默截断）。"""
    if not METRIC_NAME_RE.match(metric or ""):
        raise InvalidLabels(f"非法指标名: {metric!r}")
    items: dict[str, str] = {NAME_LABEL: metric}
    for name, value in (labels or {}).items():
        if name == NAME_LABEL:
            raise InvalidLabels("labels 中不允许出现 __name__")
        if not LABEL_NAME_RE.match(name):
            raise InvalidLabels(f"非法标签名: {name!r}")
        if not isinstance(value, str):
            raise InvalidLabels(f"标签 {name} 的值必须是字符串")
        if len(value) > MAX_LABEL_VALUE_LEN:
            raise InvalidLabels(f"标签 {name} 的值超过 {MAX_LABEL_VALUE_LEN} 字符")
        items[name] = value
    if len(items) > MAX_LABELS:
        raise InvalidLabels(f"标签数量超过上限 {MAX_LABELS}")
    return tuple(sorted(items.items()))


def labels_from_storage(label_key: str) -> Labels:
    """从数据库中的规范化字符串还原标签 tuple。"""
    obj = json.loads(label_key)
    return tuple(sorted((str(k), str(v)) for k, v in obj.items()))


def label_key(labels: Labels) -> str:
    """规范化 JSON 字符串，作为 series 的唯一键（可直接做人眼可读的调试字段）。"""
    return json.dumps(dict(labels), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def fingerprint(labels: Labels) -> str:
    return hashlib.sha1(label_key(labels).encode("utf-8")).hexdigest()[:16]


def as_dict(labels: Labels) -> dict[str, str]:
    return dict(labels)


def metric_name(labels: Labels) -> str:
    for name, value in labels:
        if name == NAME_LABEL:
            return value
    return ""


def without_name(labels: Labels) -> Labels:
    return tuple((k, v) for k, v in labels if k != NAME_LABEL)


def label_values(labels: Labels) -> dict[str, str]:
    """标签字典（不含 __name__），用于告警展示与模板渲染。"""
    return {k: v for k, v in labels if k != NAME_LABEL}


def describe(labels: Labels) -> str:
    """``metric{a="b"}`` 形式，用于日志与告警标题。"""
    name = metric_name(labels)
    rest = label_values(labels)
    if not rest:
        return name
    body = ",".join(f'{k}="{v}"' for k, v in sorted(rest.items()))
    return f"{name}{{{body}}}"
