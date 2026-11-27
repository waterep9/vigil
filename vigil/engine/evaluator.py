"""查询执行：把 AST 在时间栅格上求值。

执行模型（与 Prometheus 的 instant-vector 语义一致）：
1. 先按表达式的「最大回溯窗口」把每个选择器的样本一次性取到内存（矩阵）；
2. 对每个 step 时间点 t，求值 instant vector：选择器取 t 之前 lookback 内最近的样本，
   区间函数取 (t-range, t] 内的样本；
3. 按标签集合把各 step 的结果归并成一条时间序列。

这样实现的好处是每个选择器只查一次库，N 个 step 不会放大成 N 次查询；
代价是长区间查询会占用与「序列数 × 点数」成正比的内存，因此有 max_query_points 保护。
"""

from __future__ import annotations

import bisect
import math
import time
from dataclasses import dataclass
from typing import Sequence

from ..domain import labels as L
from ..domain.matchers import Matcher
from ..domain.query import (
    Aggregate,
    Binary,
    Call,
    Comparison,
    Node,
    Number,
    Selector,
    TopK,
    parse,
    selectors,
)
from ..storage.samples import SampleStore
from ..storage.series import SeriesStore


class QueryError(Exception):
    """带 HTTP 语义的查询错误。"""

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class EvalSample:
    labels: L.Labels
    value: float


@dataclass
class MatrixSample:
    labels: L.Labels
    points: list[tuple[int, float]]


class QueryEngine:
    def __init__(
        self,
        series: SeriesStore,
        samples: SampleStore,
        *,
        lookback_ms: int = 300_000,
        max_series: int = 500,
        max_points: int = 1_500_000,
    ):
        self.series_store = series
        self.samples = samples
        self.lookback_ms = lookback_ms
        self.max_series = max_series
        self.max_points = max_points

    # ------------------------------------------------------------------ public
    def instant(self, expr: str, at: int) -> dict:
        vector = self.instant_vector(expr, at)
        return {
            "resultType": "vector",
            "series": [
                {"labels": dict(s.labels), "value": [at, s.value]} for s in vector
            ],
        }

    def instant_vector(self, expr: str, at: int) -> list["EvalSample"]:
        """规则评估直接复用这条路径，避免把结果再序列化成 API 结构。"""
        node = self._parse(expr)
        lookback = self._lookback(node)
        ctx = _Context(self, at - lookback, at)
        return ctx.eval_vector(node, at)

    def query_range(self, expr: str, start: int, end: int, step: int) -> dict:
        if step <= 0:
            raise QueryError("step 必须大于 0")
        if end < start:
            raise QueryError("end 不能早于 start")
        node = self._parse(expr)
        steps = (end - start) // step + 1
        if steps > 20_000:
            raise QueryError("采样点过多，请增大 step 或缩小时间范围", status=422)

        lookback = self._lookback(node)
        ctx = _Context(self, start - lookback, end)
        collected: dict[L.Labels, list[list[float]]] = {}
        budget = self.max_points

        for i in range(steps):
            t = start + i * step
            for sample in ctx.eval_vector(node, t):
                series_points = collected.setdefault(sample.labels, [])
                series_points.append([t, sample.value])
                budget -= 1
                if budget < 0:
                    raise QueryError("查询点数超过上限，请缩短时间范围或增大 step", status=422)

        if len(collected) > self.max_series:
            raise QueryError(
                f"结果序列数 {len(collected)} 超过上限 {self.max_series}，请增加标签过滤",
                status=422,
            )

        return {
            "resultType": "matrix",
            "series": [
                {"labels": dict(labels), "points": points}
                for labels, points in sorted(collected.items(), key=lambda kv: kv[0])
            ],
            "stats": {
                "series": len(collected),
                "steps": steps,
                "selector_rows": ctx.selector_row_count(),
                "cached_windows": ctx.window_count(),
            },
        }

    def series(self, matchers: Sequence[Matcher], metric: str | None = None) -> list[L.Labels]:
        ids = self.series_store.match(metric, matchers)
        rows = self.series_store.get_many(ids)
        return [rows[sid].labels for sid in sorted(ids) if sid in rows]

    def rollup_query(
        self, metric: str, matchers: Sequence[Matcher], start: int, end: int, step: int
    ) -> dict:
        """下采样查询：只读 rollup，返回桶级 count/sum/min/max/avg。

        只对「已封存且物化了对应 step」的区间有效；缺失桶会被跳过而不是补 0，
        避免把"没有数据"误判成"值为 0"。
        """
        if step not in (300_000, 3_600_000):
            raise QueryError("rollup 查询的 step 只支持 300000ms 或 3600000ms", status=422)
        ids = self.series_store.match(metric, matchers)
        rows = self.series_store.get_many(ids)
        buckets = self.samples.fetch_rollup(sorted(ids), start, end, step)
        out = []
        for sid, points in buckets.items():
            if sid not in rows:
                continue
            out.append(
                {
                    "labels": dict(rows[sid].labels),
                    "points": [
                        {
                            "ts": ts,
                            "count": cnt,
                            "sum": val_sum,
                            "min": val_min,
                            "max": val_max,
                            "avg": round(val_sum / cnt, 6) if cnt else None,
                        }
                        for ts, cnt, val_sum, val_min, val_max, _last in points
                    ],
                }
            )
        out.sort(key=lambda item: str(item["labels"]))
        return {"resultType": "rollup", "step": step, "series": out}

    # ------------------------------------------------------------------ helper
    def _parse(self, expr: str) -> Node:
        from ..domain.query import QuerySyntaxError

        try:
            return parse(expr)
        except QuerySyntaxError as exc:
            raise QueryError(f"表达式解析失败: {exc}", status=422) from exc

    def _lookback(self, node: Node) -> int:
        ranges = [s.range_ms or 0 for s in selectors(node)]
        return (max(ranges) if ranges else 0) + self.lookback_ms


class _Context:
    def __init__(self, engine: QueryEngine, fetch_start: int, fetch_end: int):
        self.engine = engine
        self.fetch_start = fetch_start
        self.fetch_end = fetch_end
        self._rows: dict[int, dict[int, object]] = {}
        self._matrices: dict[int, dict[int, list[tuple[int, float]]]] = {}

    # ------------------------------------------------------------- data access
    def selector_rows(self, sel: Selector) -> dict[int, object]:
        if sel.node_id not in self._rows:
            ids = self.engine.series_store.match(sel.metric, sel.matchers)
            self._rows[sel.node_id] = self.engine.series_store.get_many(ids)
        return self._rows[sel.node_id]

    def matrix(self, sel: Selector) -> dict[int, list[tuple[int, float]]]:
        if sel.node_id not in self._matrices:
            ids = list(self.selector_rows(sel).keys())
            self._matrices[sel.node_id] = self.engine.samples.fetch(
                ids, self.fetch_start, self.fetch_end
            )
        return self._matrices[sel.node_id]

    def selector_row_count(self) -> int:
        return sum(len(rows) for rows in self._rows.values())

    def window_count(self) -> int:
        return len(self._matrices)

    # ------------------------------------------------------------------ vector
    def eval_vector(self, node: Node, t: int) -> list[EvalSample]:
        if isinstance(node, Selector):
            return self._eval_selector(node, t)
        if isinstance(node, Aggregate):
            return self._eval_aggregate(node, t)
        if isinstance(node, TopK):
            return self._eval_topk(node, t)
        if isinstance(node, Comparison):
            scalar = float(node.scalar)
            return [
                sample
                for sample in self.eval_vector(node.expr, t)
                if _compare(sample.value, node.op, scalar)
            ]
        if isinstance(node, Binary):
            return self._eval_binary(node, t)
        if isinstance(node, Call):
            return self._eval_call(node, t)
        raise QueryError(f"不支持的表达式节点 {type(node).__name__}", status=422)

    def _eval_selector(self, sel: Selector, t: int) -> list[EvalSample]:
        if sel.range_ms is not None:
            raise QueryError(
                f"区间选择器 {sel.describe()} 只能作为 rate/increase/_over_time 的参数", status=422
            )
        lookback = self.engine.lookback_ms
        rows = self.selector_rows(sel)
        out: list[EvalSample] = []
        for sid, points in self.matrix(sel).items():
            row = rows.get(sid)
            if row is None:
                continue
            value = _last_value(points, t, lookback)
            if value is not None:
                out.append(EvalSample(labels=row.labels, value=value))
        return out

    def _eval_aggregate(self, node: Aggregate, t: int) -> list[EvalSample]:
        samples = self.eval_vector(node.expr, t)
        groups: dict[L.Labels, list[float]] = {}
        for sample in samples:
            groups.setdefault(_group_key(sample.labels, node), []).append(sample.value)
        out: list[EvalSample] = []
        for key, values in groups.items():
            out.append(EvalSample(labels=key, value=_aggregate_value(node.op, values)))
        out.sort(key=lambda s: s.labels)
        return out

    def _eval_topk(self, node: TopK, t: int) -> list[EvalSample]:
        samples = self.eval_vector(node.expr, t)
        samples.sort(key=lambda s: s.value, reverse=not node.bottom)
        return samples[: max(node.k, 0)]

    def _eval_binary(self, node: Binary, t: int) -> list[EvalSample]:
        left_scalar = _maybe_scalar(node.left)
        right_scalar = _maybe_scalar(node.right)

        if left_scalar is not None and right_scalar is not None:
            raise QueryError("表达式最终是标量，无法作为序列求值", status=422)

        if right_scalar is not None:
            return [
                EvalSample(labels=s.labels, value=_arith(s.value, node.op, right_scalar))
                for s in self.eval_vector(node.left, t)
            ]
        if left_scalar is not None:
            return [
                EvalSample(labels=s.labels, value=_arith(left_scalar, node.op, s.value))
                for s in self.eval_vector(node.right, t)
            ]
        raise QueryError("暂不支持向量与向量之间的二元运算", status=422)

    def _eval_call(self, node: Call, t: int) -> list[EvalSample]:
        func = node.func
        if func in {"rate", "increase", "delta"}:
            sel = node.args[0]
            assert isinstance(sel, Selector) and sel.range_ms
            rows = self.selector_rows(sel)
            out = []
            for sid, points in self.matrix(sel).items():
                row = rows.get(sid)
                if row is None:
                    continue
                value = _range_calc(func, points, t, sel.range_ms)
                if value is not None:
                    out.append(EvalSample(labels=row.labels, value=value))
            return out

        if func.endswith("_over_time"):
            sel = node.args[0]
            assert isinstance(sel, Selector) and sel.range_ms
            rows = self.selector_rows(sel)
            out = []
            for sid, points in self.matrix(sel).items():
                row = rows.get(sid)
                if row is None:
                    continue
                window = _slice(points, t - sel.range_ms, t)
                if not window:
                    continue
                values = [v for _, v in window]
                if func == "avg_over_time":
                    value = sum(values) / len(values)
                elif func == "max_over_time":
                    value = max(values)
                elif func == "min_over_time":
                    value = min(values)
                elif func == "sum_over_time":
                    value = sum(values)
                elif func == "count_over_time":
                    value = float(len(values))
                elif func == "last_over_time":
                    value = values[-1]
                else:  # pragma: no cover
                    raise QueryError(f"未实现的函数 {func}", status=422)
                out.append(EvalSample(labels=row.labels, value=value))
            return out

        # 数学函数
        samples = self.eval_vector(node.args[0], t)
        out = []
        for sample in samples:
            value = sample.value
            if func == "abs":
                value = abs(value)
            elif func == "ceil":
                value = math.ceil(value)
            elif func == "floor":
                value = math.floor(value)
            elif func == "sqrt":
                value = math.sqrt(value) if value >= 0 else float("nan")
            elif func == "round":
                value = float(round(value))
            elif func == "clamp_max":
                value = min(value, self._scalar(_as_number(node.args[1])))
            elif func == "clamp_min":
                value = max(value, self._scalar(_as_number(node.args[1])))
            else:  # pragma: no cover
                raise QueryError(f"未实现的函数 {func}", status=422)
            if isinstance(value, float) and math.isnan(value):
                continue
            out.append(EvalSample(labels=sample.labels, value=float(value)))
        return out

    def _scalar(self, node: Number) -> float:
        return float(node.value)


# ------------------------------------------------------------------- helpers
def _as_number(node: Node) -> Number:
    if not isinstance(node, Number):
        raise QueryError("该位置需要标量常量", status=422)
    return node


def _maybe_scalar(node: Node) -> float | None:
    if isinstance(node, Number):
        return float(node.value)
    if isinstance(node, Binary) and isinstance(node.left, Number) and isinstance(node.right, Number):
        return _arith(node.left.value, node.op, node.right.value)
    return None


def _arith(left: float, op: str, right: float) -> float:
    if op == "+":
        return left + right
    if op == "-":
        return left - right
    if op == "*":
        return left * right
    if op == "/":
        if right == 0:
            return float("inf") if left > 0 else (float("-inf") if left < 0 else float("nan"))
        return left / right
    if op == "%":
        return left % right if right else float("nan")
    raise QueryError(f"未知运算符 {op}", status=422)


def _compare(value: float, op: str, scalar: float) -> bool:
    if op == ">":
        return value > scalar
    if op == "<":
        return value < scalar
    if op == ">=":
        return value >= scalar
    if op == "<=":
        return value <= scalar
    if op == "==":
        return value == scalar
    if op == "!=":
        return value != scalar
    return False


def _group_key(labels: L.Labels, node: Aggregate) -> L.Labels:
    # without 优先：parser 复用了 by 字段存 without 的标签列表
    if node.without and node.by:
        drop = set(node.by)
        return tuple((k, v) for k, v in labels if k not in drop and k != L.NAME_LABEL)
    if node.by:
        keep = set(node.by)
        return tuple((k, v) for k, v in labels if k in keep)
    return ()


def _aggregate_value(op: str, values: list[float]) -> float:
    if op == "sum":
        return float(sum(values))
    if op == "avg":
        return float(sum(values) / len(values))
    if op == "min":
        return float(min(values))
    if op == "max":
        return float(max(values))
    if op == "count":
        return float(len(values))
    if op == "stddev":
        mean = sum(values) / len(values)
        return float(math.sqrt(sum((v - mean) ** 2 for v in values) / len(values)))
    raise QueryError(f"未知聚合算子 {op}", status=422)


def _slice(points: Sequence[tuple[int, float]], low: int, high: int) -> list[tuple[int, float]]:
    # 左开区间 (low, high]，bisect 的 key 直接作用在元组的第 0 位，避免复制时间戳数组
    lo = bisect.bisect_right(points, low, key=lambda p: p[0])
    hi = bisect.bisect_right(points, high, key=lambda p: p[0])
    return list(points[lo:hi])


def _last_value(
    points: Sequence[tuple[int, float]], t: int, lookback: int
) -> float | None:
    idx = bisect.bisect_right(points, t, key=lambda p: p[0]) - 1
    if idx < 0:
        return None
    ts, value = points[idx]
    if ts < t - lookback:
        return None
    return value


def _range_calc(
    func: str, points: Sequence[tuple[int, float]], t: int, range_ms: int
) -> float | None:
    window = _slice(points, t - range_ms, t)
    if len(window) < 2:
        return None
    total = 0.0
    prev = window[0][1]
    for _, value in window[1:]:
        if value >= prev:
            total += value - prev
        # 计数器回绕：当前值变小视为重置，增量按当前值累计
        else:
            total += value
        prev = value
    span = (window[-1][0] - window[0][0]) / 1000.0
    if func == "increase":
        return total
    if func == "delta":
        return window[-1][1] - window[0][1]
    if span <= 0:
        return None
    return total / span


def now_ms() -> int:
    return int(time.time() * 1000)
