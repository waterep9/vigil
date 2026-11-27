"""查询表达式：PromQL 子集的词法/语法分析与 AST。

支持范围（有意裁剪，覆盖告警与看板 90% 的场景）：

* 选择器：``metric{label="v", label!="v", label=~"re", label!~"re"}``，可带区间 ``[5m]``；
* 聚合：``sum/avg/min/max/count/stddev``，支持 ``by (..)`` / ``without (..)``；
* 函数：``rate/increase/abs/ceil/floor/sqrt/round/clamp_max/clamp_min`` 与
  ``avg_over_time/max_over_time/min_over_time/sum_over_time/count_over_time/last_over_time``；
* TopK：``topk(5, expr)`` / ``bottomk(5, expr)``；
* 标量运算与阈值过滤：``expr > 5``、``expr * 100``。

明确不支持（README 的"设计取舍"里写清）：向量间二元运算、子查询、``offset``、
``@ modifier``、``absent()``。这些缺失不影响告警判定，但能省掉大量语义边界。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Iterator

from .matchers import InvalidMatcher, Matcher

DURATION_UNITS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000,
                  "w": 604_800_000, "y": 31_536_000_000}

AGGREGATORS = {"sum", "avg", "min", "max", "count", "stddev"}
TOP_K = {"topk": False, "bottomk": True}
RANGE_FUNCS = {"rate", "increase", "delta", "avg_over_time", "max_over_time",
               "min_over_time", "sum_over_time", "count_over_time", "last_over_time"}
MATH_FUNCS = {"abs", "ceil", "floor", "sqrt", "round", "clamp_max", "clamp_min"}


class QuerySyntaxError(ValueError):
    pass


# ------------------------------------------------------------------------ AST
@dataclass
class Node:
    def max_lookback_ms(self) -> int:  # pragma: no cover - 抽象
        raise NotImplementedError


@dataclass
class Number(Node):
    value: float

    def max_lookback_ms(self) -> int:
        return 0


@dataclass
class Selector(Node):
    metric: str | None
    matchers: list[Matcher] = field(default_factory=list)
    range_ms: int | None = None
    node_id: int = 0

    def max_lookback_ms(self) -> int:
        return self.range_ms if self.range_ms is not None else -1

    def describe(self) -> str:
        body = ",".join(m.describe() for m in self.matchers)
        text = self.metric or ""
        if self.matchers:
            text = f"{text}{{{body}}}"
        if self.range_ms:
            text = f"{text}[{self.range_ms}ms]"
        return text


@dataclass
class Aggregate(Node):
    op: str
    expr: Node
    by: list[str] | None = None
    without: bool = False

    def max_lookback_ms(self) -> int:
        return self.expr.max_lookback_ms()


@dataclass
class Call(Node):
    func: str
    args: list[Node]

    def max_lookback_ms(self) -> int:
        if self.func in RANGE_FUNCS:
            sel = _first_selector(self.args[0]) if self.args else None
            if sel is not None and sel.range_ms:
                return sel.range_ms
            return 0
        return max((a.max_lookback_ms() for a in self.args), default=0)


@dataclass
class TopK(Node):
    k: int
    expr: Node
    bottom: bool = False

    def max_lookback_ms(self) -> int:
        return self.expr.max_lookback_ms()


@dataclass
class Binary(Node):
    op: str
    left: Node
    right: Node

    def max_lookback_ms(self) -> int:
        return max(self.left.max_lookback_ms(), self.right.max_lookback_ms())


@dataclass
class Comparison(Node):
    op: str
    expr: Node
    scalar: float

    def max_lookback_ms(self) -> int:
        return self.expr.max_lookback_ms()


def _first_selector(node: Node) -> Selector | None:
    if isinstance(node, Selector):
        return node
    return None


def walk(node: Node) -> Iterator[Node]:
    yield node
    if isinstance(node, Aggregate):
        yield from walk(node.expr)
    elif isinstance(node, Call):
        for arg in node.args:
            yield from walk(arg)
    elif isinstance(node, TopK):
        yield from walk(node.expr)
    elif isinstance(node, Binary):
        yield from walk(node.left)
        yield from walk(node.right)
    elif isinstance(node, Comparison):
        yield from walk(node.expr)


# -------------------------------------------------------------------- scanner
TOKEN_RE = re.compile(
    r"""\s*(?:
        (?P<duration>\d+(?:ms|s|m|h|d|w|y))(?![a-zA-Z0-9_:])
      | (?P<number>\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)
      | (?P<string>"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')
      | (?P<ident>[a-zA-Z_:][a-zA-Z0-9_:]*)
      | (?P<op>!=|=~|!~|==|>=|<=|[{}()\[\],=<>+\-*/%])
    )""",
    re.VERBOSE,
)


@dataclass
class Token:
    kind: str
    value: str
    pos: int


def tokenize(text: str) -> list[Token]:
    tokens: list[Token] = []
    pos = 0
    while pos < len(text):
        if text[pos].isspace():
            pos += 1
            continue
        m = TOKEN_RE.match(text, pos)
        if not m or m.end() == pos:
            raise QuerySyntaxError(f"无法识别的字符 {text[pos]!r}（位置 {pos}）")
        kind = m.lastgroup or ""
        tokens.append(Token(kind=kind, value=m.group(kind), pos=pos))
        pos = m.end()
    tokens.append(Token(kind="eof", value="", pos=len(text)))
    return tokens


def _unquote(raw: str) -> str:
    body = raw[1:-1]
    return re.sub(r"\\(.)", r"\1", body)


def parse_duration(text: str) -> int:
    m = re.fullmatch(r"(\d+)(ms|s|m|h|d|w|y)", text)
    if not m:
        raise QuerySyntaxError(f"非法时间长度 {text!r}")
    return int(m.group(1)) * DURATION_UNITS[m.group(2)]


# --------------------------------------------------------------------- parser
class Parser:
    def __init__(self, text: str):
        self.text = text
        self.tokens = tokenize(text)
        self.pos = 0
        self._node_seq = 0

    # -- token helpers
    @property
    def current(self) -> Token:
        return self.tokens[self.pos]

    def advance(self) -> Token:
        tok = self.tokens[self.pos]
        self.pos += 1
        return tok

    def expect(self, kind: str, value: str | None = None) -> Token:
        tok = self.current
        if tok.kind != kind or (value is not None and tok.value != value):
            raise QuerySyntaxError(
                f"期望 {value or kind}，实际 {tok.value or '<结束>'}（位置 {tok.pos}）"
            )
        return self.advance()

    def match_op(self, *values: str) -> Token | None:
        tok = self.current
        if tok.kind == "op" and tok.value in values:
            return self.advance()
        return None

    # -- grammar
    def parse(self) -> Node:
        node = self.parse_comparison()
        if self.current.kind != "eof":
            raise QuerySyntaxError(f"多余的内容 {self.current.value!r}（位置 {self.current.pos}）")
        return node

    def parse_comparison(self) -> Node:
        node = self.parse_additive()
        tok = self.current
        if tok.kind == "op" and tok.value in {">", "<", ">=", "<=", "==", "!="}:
            self.advance()
            rhs = self.parse_additive()
            if not isinstance(rhs, Number):
                raise QuerySyntaxError("比较运算右侧目前只支持标量常量")
            return Comparison(op=tok.value, expr=node, scalar=rhs.value)
        return node

    def parse_additive(self) -> Node:
        node = self.parse_multiplicative()
        while True:
            tok = self.match_op("+", "-")
            if tok is None:
                return node
            node = Binary(op=tok.value, left=node, right=self.parse_multiplicative())

    def parse_multiplicative(self) -> Node:
        node = self.parse_unary()
        while True:
            tok = self.match_op("*", "/", "%")
            if tok is None:
                return node
            node = Binary(op=tok.value, left=node, right=self.parse_unary())

    def parse_unary(self) -> Node:
        tok = self.match_op("-", "+")
        if tok is None:
            return self.parse_primary()
        operand = self.parse_unary()
        if tok.value == "+":
            return operand
        if isinstance(operand, Number):
            return Number(value=-operand.value)
        return Binary(op="*", left=operand, right=Number(value=-1.0))

    def parse_primary(self) -> Node:
        tok = self.current

        if tok.kind == "number":
            self.advance()
            return Number(value=float(tok.value))

        if tok.kind == "op" and tok.value == "(":
            self.advance()
            node = self.parse_comparison()
            self.expect("op", ")")
            return node

        if tok.kind == "op" and tok.value == "{":
            return self.parse_selector(None)

        if tok.kind == "ident":
            name = tok.value
            if name in AGGREGATORS:
                return self.parse_aggregate()
            if name in TOP_K:
                return self.parse_topk()
            if name in RANGE_FUNCS or name in MATH_FUNCS:
                return self.parse_call()
            self.advance()
            return self.parse_selector(name)

        raise QuerySyntaxError(f"无法解析的表达式片段 {tok.value!r}（位置 {tok.pos}）")

    def parse_selector(self, metric: str | None) -> Selector:
        matchers: list[Matcher] = []
        if self.match_op("{"):
            while True:
                if self.match_op("}"):
                    break
                label_tok = self.expect("ident")
                op_tok = self.current
                if op_tok.kind != "op" or op_tok.value not in {"=", "!=", "=~", "!~"}:
                    raise QuerySyntaxError(f"非法匹配器运算符 {op_tok.value!r}")
                self.advance()
                value_tok = self.expect("string")
                try:
                    matchers.append(
                        Matcher(name=label_tok.value, op=op_tok.value, value=_unquote(value_tok.value))
                    )
                except InvalidMatcher as exc:
                    raise QuerySyntaxError(str(exc)) from exc
                if self.match_op(","):
                    continue
                self.expect("op", "}")
                break

        range_ms: int | None = None
        if self.match_op("["):
            dur = self.expect("duration")
            range_ms = parse_duration(dur.value)
            self.expect("op", "]")

        self._node_seq += 1
        return Selector(metric=metric, matchers=matchers, range_ms=range_ms, node_id=self._node_seq)

    def parse_aggregate(self) -> Node:
        op = self.advance().value
        by: list[str] | None = None
        without = False

        if self.current.kind == "ident" and self.current.value in {"by", "without"}:
            without = self.advance().value == "without"
            by = self.parse_label_list()

        self.expect("op", "(")
        expr = self.parse_comparison()
        self.expect("op", ")")

        if by is None and self.current.kind == "ident" and self.current.value in {"by", "without"}:
            without = self.advance().value == "without"
            by = self.parse_label_list()

        return Aggregate(op=op, expr=expr, by=by, without=without)

    def parse_label_list(self) -> list[str]:
        self.expect("op", "(")
        names: list[str] = []
        while True:
            if self.match_op(")"):
                break
            names.append(self.expect("ident").value)
            if self.match_op(","):
                continue
            self.expect("op", ")")
            break
        if not names:
            raise QuerySyntaxError("by/without 需要一个以上的标签名")
        return names

    def parse_topk(self) -> Node:
        bottom = TOP_K[self.advance().value]
        self.expect("op", "(")
        k_tok = self.expect("number")
        self.expect("op", ",")
        expr = self.parse_comparison()
        self.expect("op", ")")
        return TopK(k=int(float(k_tok.value)), expr=expr, bottom=bottom)

    def parse_call(self) -> Node:
        func = self.advance().value
        self.expect("op", "(")
        args: list[Node] = []
        if not (self.current.kind == "op" and self.current.value == ")"):
            while True:
                args.append(self.parse_comparison())
                if self.match_op(","):
                    continue
                break
        self.expect("op", ")")

        if func in RANGE_FUNCS:
            if len(args) != 1 or not isinstance(args[0], Selector) or not args[0].range_ms:
                raise QuerySyntaxError(f"{func}() 需要且仅需要一个带区间选择器的参数，如 {func}(m[5m])")
        elif func in {"clamp_max", "clamp_min"}:
            if len(args) != 2 or not isinstance(args[1], Number):
                raise QuerySyntaxError(f"{func}() 需要 (向量, 标量) 两个参数")
        elif func in MATH_FUNCS and len(args) != 1:
            raise QuerySyntaxError(f"{func}() 只需要一个参数")
        return Call(func=func, args=args)


def parse(text: str) -> Node:
    if not text or not text.strip():
        raise QuerySyntaxError("表达式不能为空")
    return Parser(text).parse()


def selectors(node: Node) -> list[Selector]:
    return [n for n in walk(node) if isinstance(n, Selector)]
