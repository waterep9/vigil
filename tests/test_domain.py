from __future__ import annotations

import pytest

from vigil.domain import labels as L
from vigil.domain.matchers import InvalidMatcher, Matcher
from vigil.domain.query import (
    Aggregate,
    Binary,
    Call,
    Comparison,
    QuerySyntaxError,
    Selector,
    TopK,
    parse,
    parse_duration,
    selectors,
    walk,
)


# --------------------------------------------------------------------- labels
def test_labels_canonical_order():
    a = L.make_labels("cpu", {"b": "2", "a": "1"})
    b = L.make_labels("cpu", {"a": "1", "b": "2"})
    assert a == b
    assert L.label_key(a) == '{"__name__":"cpu","a":"1","b":"2"}'
    assert L.fingerprint(a) == L.fingerprint(b)


def test_labels_reject_bad_metric_name():
    with pytest.raises(L.InvalidLabels):
        L.make_labels("bad name")


def test_labels_reject_name_override():
    with pytest.raises(L.InvalidLabels):
        L.make_labels("cpu", {"__name__": "other"})


def test_labels_reject_too_long_value():
    with pytest.raises(L.InvalidLabels):
        L.make_labels("cpu", {"host": "x" * 600})


def test_describe_and_metric_name():
    labels = L.make_labels("http_requests_total", {"service": "api"})
    assert L.metric_name(labels) == "http_requests_total"
    assert L.describe(labels) == 'http_requests_total{service="api"}'
    assert L.without_name(labels) == (("service", "api"),)


def test_labels_from_storage_roundtrip():
    labels = L.make_labels("m", {"x": "1"})
    assert L.labels_from_storage(L.label_key(labels)) == labels


# ------------------------------------------------------------------- matchers
def test_matcher_equality_and_missing_label():
    labels = L.make_labels("m", {"env": "prod"})
    assert Matcher("env", "=", "prod").match(labels)
    assert not Matcher("env", "=", "dev").match(labels)
    # 缺失标签按空串处理
    assert Matcher("zone", "=", "").match(labels)
    assert Matcher("env", "!=", "dev").match(labels)


def test_matcher_regex_is_full_match():
    labels = L.make_labels("m", {"service": "api-gateway"})
    assert Matcher("service", "=~", "api.*").match(labels)
    assert not Matcher("service", "=~", "api").match(labels)
    assert Matcher("service", "!~", "web").match(labels)


def test_matcher_invalid_regex():
    with pytest.raises(InvalidMatcher):
        Matcher("service", "=~", "([")


# --------------------------------------------------------------------- parser
def test_parse_bare_metric():
    node = parse("http_requests_total")
    assert isinstance(node, Selector)
    assert node.metric == "http_requests_total"
    assert node.matchers == []


def test_parse_selector_with_matchers():
    node = parse('http_requests_total{service="api",env!="dev",path=~"/v[0-9]+"}')
    assert isinstance(node, Selector)
    assert node.metric == "http_requests_total"
    assert [m.op for m in node.matchers] == ["=", "!=", "=~"]


def test_parse_selector_without_metric():
    node = parse('{__name__="up"}')
    assert isinstance(node, Selector)
    assert node.metric is None


def test_parse_aggregation_with_by():
    node = parse('sum by (service) (rate(http_requests_total[5m]))')
    assert isinstance(node, Aggregate)
    assert node.op == "sum"
    assert node.by == ["service"]
    inner = node.expr
    assert isinstance(inner, Call)
    assert inner.func == "rate"
    assert inner.args[0].range_ms == 300_000


def test_parse_aggregation_trailing_by():
    node = parse("avg(queue_depth) by (service, env)")
    assert isinstance(node, Aggregate)
    assert node.by == ["service", "env"]


def test_parse_without():
    node = parse("max(queue_depth) without (instance)")
    assert isinstance(node, Aggregate)
    assert node.without is True
    assert node.by == ["instance"]


def test_parse_comparison():
    node = parse("queue_depth > 100")
    assert isinstance(node, Comparison)
    assert node.op == ">"
    assert node.scalar == 100.0


def test_parse_scalar_arithmetic():
    node = parse("http_errors_total / 2 > 1")
    assert isinstance(node, Comparison)
    assert isinstance(node.expr, Binary)
    assert node.expr.op == "/"


def test_parse_topk():
    node = parse("topk(3, queue_depth)")
    assert isinstance(node, TopK)
    assert node.k == 3
    assert node.bottom is False
    assert parse("bottomk(2, queue_depth)").bottom is True


def test_parse_durations():
    assert parse_duration("500ms") == 500
    assert parse_duration("5m") == 300_000
    assert parse_duration("2h") == 7_200_000
    assert parse_duration("1d") == 86_400_000


def test_parse_errors():
    for bad in ["", "sum(", "rate(http_requests_total)", "topk(1)", 'm{a="b"', "m >"]:
        with pytest.raises(QuerySyntaxError):
            parse(bad)


def test_parse_vector_comparison_rejected():
    with pytest.raises(QuerySyntaxError):
        parse("a > b")


def test_walk_and_selectors():
    node = parse('sum by (service) (rate(http_requests_total{env="prod"}[5m])) > 1')
    assert len(list(walk(node))) >= 4
    found = selectors(node)
    assert len(found) == 1
    assert found[0].metric == "http_requests_total"
