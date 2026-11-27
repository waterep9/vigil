from __future__ import annotations

import pytest

from vigil.domain import labels as L
from vigil.domain.matchers import Matcher
from vigil.storage.samples import decode_samples, encode_samples

from conftest import push, series

WINDOW = 300_000


def test_encode_decode_roundtrip():
    points = [(1_700_000_000_000, 1.5), (1_700_000_060_000, 2.5), (1_700_000_999_999, -3.25)]
    payload, raw = encode_samples(points)
    assert raw == len(points) * 16
    assert decode_samples(payload) == points


def test_block_compression_is_effective():
    points = [(1_700_000_000_000 + i * 60_000, 42.0 + (i % 5)) for i in range(200)]
    payload, raw = encode_samples(points)
    assert len(payload) < raw / 3, "规则采样点应能压到 1/3 以下"


def test_encode_empty():
    payload, raw = encode_samples([])
    assert payload == b"" and raw == 0
    assert decode_samples(b"") == []


def test_series_postings_lookup(runtime, clock):
    now = clock.now_ms()
    push(
        runtime,
        [
            {"metric": "m", "labels": {"service": "api", "env": "prod"}, "value": 1, "ts": now},
            {"metric": "m", "labels": {"service": "web", "env": "prod"}, "value": 2, "ts": now},
            {"metric": "m", "labels": {"service": "api", "env": "dev"}, "value": 3, "ts": now},
        ],
    )
    assert runtime.series.count() == 3

    ids = runtime.series.match("m", [Matcher("service", "=", "api")])
    assert len(ids) == 2

    ids = runtime.series.match("m", [Matcher("service", "=", "api"), Matcher("env", "=", "dev")])
    assert len(ids) == 1

    ids = runtime.series.match("m", [Matcher("service", "=~", "a.+")])
    assert len(ids) == 2

    ids = runtime.series.match("m", [Matcher("env", "!=", "prod")])
    assert len(ids) == 1

    # 只有负向匹配器也要能走索引
    ids = runtime.series.match("m", [Matcher("service", "!~", "api")])
    assert len(ids) == 1


def test_fetch_merges_head_and_blocks(runtime, clock):
    now = clock.now_ms()
    base = now - 1_800_000
    points = series(
        "m", {"service": "api"}, base, base + 600_000, 60_000, lambda i: float(i)
    )
    push(runtime, points)

    before = runtime.samples.fetch([1], base, base + 600_000)[1]
    assert len(before) == 11

    report = runtime.samples.compact(now, seal_delay_ms=0)
    assert report.sealed_blocks >= 1
    assert runtime.samples.stats()["blocks"] >= 1

    after = runtime.samples.fetch([1], base, base + 600_000)[1]
    assert after == before


def test_compaction_keeps_open_window_in_head(runtime, clock):
    now = clock.now_ms()
    recent_ts = now - 10_000
    push(runtime, [{"metric": "m", "labels": {}, "value": 1.0, "ts": recent_ts}])
    report = runtime.samples.compact(now, seal_delay_ms=0)
    assert report.sealed_blocks == 0
    assert runtime.samples.stats()["head_samples"] == 1


def test_compaction_produces_rollups(runtime, clock):
    now = clock.now_ms()
    base = now - 7_200_000
    values = {}
    for i in range(21):
        ts = base + i * 60_000
        value = float(i)
        values[ts] = value
        push(runtime, [{"metric": "m", "labels": {"service": "api"}, "value": value, "ts": ts}])

    report = runtime.samples.compact(now, seal_delay_ms=0)
    assert report.sealed_samples == 21
    assert report.rollup_rows > 0
    assert report.payload_bytes > 0

    sid = runtime.series.match("m", [])[0]
    rows = runtime.samples.fetch_rollup([sid], base, base + 1_200_000, WINDOW)
    assert rows, "应物化出 5 分钟桶"

    for bucket_ts, count, total, minimum, maximum, last in rows[sid]:
        expected = [v for ts, v in values.items() if ts - ts % WINDOW == bucket_ts]
        assert count == len(expected)
        assert total == pytest.approx(sum(expected))
        assert minimum == pytest.approx(min(expected))
        assert maximum == pytest.approx(max(expected))
        assert last == pytest.approx(expected[-1])


def test_compaction_is_idempotent(runtime, clock):
    now = clock.now_ms()
    base = now - 1_800_000
    push(runtime, series("m", {}, base, base + 300_000, 60_000, lambda i: float(i)))
    first = runtime.samples.compact(now, seal_delay_ms=0)
    second = runtime.samples.compact(now, seal_delay_ms=0)
    assert first.sealed_blocks >= 1
    assert second.sealed_blocks == 0
    stats = runtime.samples.stats()
    assert stats["head_samples"] == 0


def test_purge_respects_retention(runtime, clock):
    now = clock.now_ms()
    push(runtime, [{"metric": "m", "labels": {}, "value": 1.0, "ts": now - 3 * 86_400_000}])
    push(runtime, [{"metric": "m", "labels": {}, "value": 2.0, "ts": now - 60_000}])
    runtime.samples.purge(now, raw_retention_ms=86_400_000, rollup_retention_ms=7 * 86_400_000)
    remaining = runtime.samples.stats()["head_samples"]
    assert remaining == 1


def test_lease_excludes_second_holder(runtime, clock):
    now = clock.now_ms()
    owner = runtime.leases.acquire("compactor", ttl_ms=1_000, now=now)
    assert owner is not None
    assert runtime.leases.acquire("compactor", ttl_ms=1_000, now=now) is None

    # 过期后可被抢占
    later = now + 2_000
    assert runtime.leases.acquire("compactor", ttl_ms=1_000, now=later) is not None


def test_series_label_key_is_unique_per_series(runtime, clock):
    now = clock.now_ms()
    push(
        runtime,
        [
            {"metric": "m", "labels": {"a": "1"}, "value": 1, "ts": now},
            {"metric": "m", "labels": {"a": "1"}, "value": 2, "ts": now + 1},
        ],
    )
    assert runtime.series.count() == 1
    labels = runtime.series.match("m", [])
    row = runtime.series.get(labels[0])
    assert L.describe(row.labels) == 'm{a="1"}'
