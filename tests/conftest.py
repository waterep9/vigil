from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from vigil.api.app import create_app
from vigil.config import Settings, Token
from vigil.engine.stats import ManualClock

ADMIN = "test-admin-token"
OPERATOR = "test-operator-token"
VIEWER = "test-viewer-token"
AGENT = "test-agent-token"

START_MS = 1_700_000_000_000


def make_settings(tmp_path, **overrides) -> Settings:
    settings = Settings(
        data_dir=tmp_path,
        db_name="test.db",
        worker_enabled=False,
        block_window_ms=300_000,
        seal_delay_ms=0,
        eval_interval_ms=10_000,
        dispatch_interval_ms=1_000,
        compact_interval_ms=10_000,
        ingest_rate_per_sec=100_000,
        ingest_burst=100_000,
        tokens=[
            Token(ADMIN, "admin", "admin"),
            Token(OPERATOR, "operator", "operator"),
            Token(VIEWER, "viewer", "viewer"),
            Token(AGENT, "agent", "agent"),
        ],
    )
    for key, value in overrides.items():
        setattr(settings, key, value)
    return settings


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock(START_MS)


@pytest.fixture
def settings(tmp_path, clock):
    return make_settings(tmp_path)


@pytest.fixture
def app(settings, clock):
    return create_app(settings, clock=clock)


@pytest.fixture
def runtime(app):
    return app.state.runtime


@pytest.fixture
def client(app):
    with TestClient(app) as test_client:
        test_client.headers.update({"X-API-Token": ADMIN})
        yield test_client


@pytest.fixture
def viewer_client(app):
    with TestClient(app) as test_client:
        test_client.headers.update({"X-API-Token": VIEWER})
        yield test_client


@pytest.fixture
def agent_client(app):
    with TestClient(app) as test_client:
        test_client.headers.update({"X-API-Token": AGENT})
        yield test_client


def push(runtime, samples, now=None):
    """直接走写入服务，省掉 HTTP 开销（集成测试里用 HTTP 的另有覆盖）。"""
    at = runtime.clock.now_ms() if now is None else now
    return runtime.ingest.ingest(actor="test", payload=samples, batch_id=None, now=at)


def series(metric, labels, start, end, step, value_fn):
    """生成一段样本序列，value_fn(i) -> float。"""
    out = []
    i = 0
    ts = start
    while ts <= end:
        out.append({"metric": metric, "labels": labels, "value": value_fn(i), "ts": ts})
        ts += step
        i += 1
    return out
