from __future__ import annotations

import pytest

from vigil.domain import labels as L
from vigil.domain.matchers import Matcher
from vigil.engine.evaluator import QueryError

from conftest import make_settings, push


@pytest.fixture
def data(runtime, clock):
    now = clock.now_ms()
    base = now - (now % 60_000) - 600_000
    points = []
    for i in range(11):
        ts = base + i * 60_000
        points.append(
            {"metric": "http_requests_total", "labels": {"service": "api", "env": "prod"},
             "value": 100 + 10 * i, "ts": ts}
        )
        points.append(
            {"metric": "http_requests_total", "labels": {"service": "web", "env": "prod"},
             "value": 200 + 5 * i, "ts": ts}
        )
        points.append(
            {"metric": "queue_depth", "labels": {"service": "api", "env": "prod"},
             "value": float(i), "ts": ts}
        )
        points.append(
            {"metric": "queue_depth", "labels": {"service": "web", "env": "prod"},
             "value": float(10 + i), "ts": ts}
        )
    push(runtime, points)
    return {"now": now, "base": base, "last": base + 600_000, "points": points}


def _values(result):
    return {L.describe(tuple(sorted(item["labels"].items()))): item for item in result["series"]}


def test_instant_last_value(runtime, data):
    result = runtime.query.instant("http_requests_total", data["last"])
    series = {item["labels"]["service"]: item["value"][1] for item in result["series"]}
    assert series == {"api": 200.0, "web": 250.0}


def test_instant_lookback_expired_returns_empty(runtime, data):
    result = runtime.query.instant("http_requests_total", data["last"] + 400_000)
    assert result["series"] == []


def test_range_query_grid(runtime, data):
    result = runtime.query.query_range("http_requests_total", data["base"], data["last"], 60_000)
    assert len(result["series"]) == 2
    api = next(item for item in result["series"] if item["labels"]["service"] == "api")
    assert len(api["points"]) == 11
    assert api["points"][0] == [data["base"], 100.0]
    assert api["points"][-1] == [data["last"], 200.0]
    assert result["stats"]["steps"] == 11


def test_rate_is_per_second(runtime, data):
    result = runtime.query.instant('rate(http_requests_total{service="api"}[2m])', data["last"])
    assert len(result["series"]) == 1
    assert result["series"][0]["value"][1] == pytest.approx(10 / 60, rel=1e-6)


def test_rate_handles_counter_reset(runtime, clock):
    now = clock.now_ms()
    base = now - 300_000
    values = [10, 20, 5, 15]
    for i, value in enumerate(values):
        push(
            runtime,
            [{"metric": "c", "labels": {"svc": "x"}, "value": value, "ts": base + i * 60_000}],
        )
    result = runtime.query.instant("rate(c[4m])", base + 180_000)
    # 10 + (重置后 5) + 10 = 25，跨度 180s
    assert result["series"][0]["value"][1] == pytest.approx(25 / 180, rel=1e-6)


def test_increase_and_over_time(runtime, data):
    inc = runtime.query.instant("increase(http_requests_total{service=\"api\"}[5m])", data["last"])
    assert inc["series"][0]["value"][1] == pytest.approx(40.0)
    avg = runtime.query.instant("avg_over_time(queue_depth{service=\"web\"}[5m])", data["last"])
    assert avg["series"][0]["value"][1] == pytest.approx(18.0)


def test_aggregation_by_label(runtime, data):
    result = runtime.query.instant("sum by (env) (http_requests_total)", data["last"])
    assert len(result["series"]) == 1
    assert result["series"][0]["labels"] == {"env": "prod"}
    assert result["series"][0]["value"][1] == pytest.approx(450.0)


def test_aggregation_without_label(runtime, data):
    result = runtime.query.instant("max without (service) (queue_depth)", data["last"])
    assert len(result["series"]) == 1
    assert result["series"][0]["labels"] == {"env": "prod"}
    assert result["series"][0]["value"][1] == pytest.approx(20.0)


def test_aggregation_global_drops_all_labels(runtime, data):
    result = runtime.query.instant("sum(http_requests_total)", data["last"])
    assert result["series"][0]["labels"] == {}
    assert result["series"][0]["value"][1] == pytest.approx(450.0)


def test_count_and_avg(runtime, data):
    count = runtime.query.instant("count(queue_depth)", data["last"])
    assert count["series"][0]["value"][1] == 2.0
    avg = runtime.query.instant("avg by (service) (queue_depth)", data["last"])
    values = {item["labels"]["service"]: item["value"][1] for item in avg["series"]}
    assert values == {"api": 10.0, "web": 20.0}


def test_comparison_filters_series(runtime, data):
    result = runtime.query.instant("queue_depth > 15", data["last"])
    assert len(result["series"]) == 1
    assert result["series"][0]["labels"]["service"] == "web"


def test_scalar_arithmetic(runtime, data):
    result = runtime.query.instant("queue_depth / 2 > 9", data["last"])
    assert [item["labels"]["service"] for item in result["series"]] == ["web"]


def test_topk(runtime, data):
    result = runtime.query.instant("topk(1, queue_depth)", data["last"])
    assert len(result["series"]) == 1
    assert result["series"][0]["labels"]["service"] == "web"
    bottom = runtime.query.instant("bottomk(1, queue_depth)", data["last"])
    assert bottom["series"][0]["labels"]["service"] == "api"


def test_math_functions(runtime, data):
    result = runtime.query.instant("clamp_max(queue_depth, 5)", data["last"])
    values = {item["labels"]["service"]: item["value"][1] for item in result["series"]}
    assert values == {"api": 5.0, "web": 5.0}
    floored = runtime.query.instant("floor(avg(queue_depth) by (service))", data["last"])
    assert floored["series"]


def test_series_matching_returns_labels(runtime, data):
    labels = runtime.query.series([Matcher("service", "=~", "a.*")], "queue_depth")
    assert len(labels) == 1
    assert L.metric_name(labels[0]) == "queue_depth"


def test_range_errors(runtime, data):
    with pytest.raises(QueryError):
        runtime.query.query_range("up", data["last"], data["base"], 60_000)
    with pytest.raises(QueryError):
        runtime.query.query_range("up", data["base"], data["last"], 0)
    with pytest.raises(QueryError):
        runtime.query.instant("sum(", data["last"])


def test_series_guard(settings, clock, tmp_path):
    from vigil.api.app import create_app

    limited = make_settings(tmp_path, db_name="guard.db", max_query_series=1)
    app = create_app(limited, clock=clock)
    runtime = app.state.runtime
    now = clock.now_ms()
    push(
        runtime,
        [
            {"metric": "m", "labels": {"a": "1"}, "value": 1, "ts": now},
            {"metric": "m", "labels": {"a": "2"}, "value": 1, "ts": now},
        ],
    )
    with pytest.raises(QueryError) as exc:
        runtime.query.query_range("m", now, now, 60_000)
    assert exc.value.status == 422
    app.state.runtime.close()


def test_rollup_query_after_compaction(runtime, clock):
    now = clock.now_ms()
    base = now - 7_200_000
    for i in range(15):
        ts = base + i * 60_000
        push(runtime, [{"metric": "cpu", "labels": {"host": "a"}, "value": float(i + 1), "ts": ts}])

    runtime.samples.compact(now, seal_delay_ms=0)
    result = runtime.query.rollup_query(
        "cpu", [], base, base + 900_000, step=300_000
    )
    assert result["resultType"] == "rollup"
    assert result["series"], "封存后应有下采样数据"
    buckets = result["series"][0]["points"]
    assert buckets[0]["count"] >= 1
    assert buckets[0]["avg"] == pytest.approx(buckets[0]["sum"] / buckets[0]["count"])

    with pytest.raises(QueryError):
        runtime.query.rollup_query("cpu", [], base, base + 900_000, step=60_000)


def test_rollup_ignores_missing_buckets(runtime, clock):
    now = clock.now_ms()
    result = runtime.query.rollup_query("nothing", [], now - 3_600_000, now, step=300_000)
    assert result["series"] == []
