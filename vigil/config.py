"""配置：全部来自环境变量，带安全的开发默认值。

生产上应当把 token 换成随机值并放到密钥管理里；默认值只用于本地演示，
启动时会打印一条告警日志提醒。
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _int(name: str, default: int, minimum: int | None = None) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:  # pragma: no cover - 配置错误直接失败
        raise SystemExit(f"环境变量 {name} 必须是整数，收到 {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise SystemExit(f"环境变量 {name} 不能小于 {minimum}")
    return value


def _float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return float(raw)


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.lower() in {"1", "true", "yes", "on"}


@dataclass
class Token:
    value: str
    actor: str
    role: str


ROLE_SCOPES: dict[str, set[str]] = {
    "admin": {"read", "write", "ingest", "admin"},
    "operator": {"read", "write"},
    "viewer": {"read"},
    "agent": {"ingest"},
}


@dataclass
class Settings:
    # ---- 存储 ----
    data_dir: Path = field(default_factory=lambda: Path(os.environ.get("VIGIL_DATA_DIR", "data")))
    db_name: str = "vigil.db"

    # ---- 时序存储参数 ----
    # 一个 block 覆盖的时间窗口（毫秒）。生产建议 2h，演示默认 5min 便于观察封存。
    block_window_ms: int = 300_000
    # block 结束后再等待多久才封存（等待迟到样本落盘）
    seal_delay_ms: int = 60_000
    # 原始样本保留时长
    raw_retention_ms: int = 86_400_000
    # 下采样保留时长
    rollup_retention_ms: int = 7 * 86_400_000
    # 允许的时钟偏移（未来时间样本）
    max_future_skew_ms: int = 300_000
    # 单次查询最大返回序列数 / 每条序列最大点数
    max_query_series: int = 500
    max_query_points: int = 1_500_000
    # instant 查询向其前回溯多久找最近样本
    lookback_ms: int = 300_000
    max_series: int = 200_000
    # 进程内并发扫描的行式读并发度（1 = 串行，见 SampleStore 的说明）
    read_concurrency: int = 1
    # 进程内并发扫描的行式读并发度（1 = 串行，见 SampleStore 的说明）
    read_concurrency: int = 1

    # ---- 写入 ----
    max_samples_per_batch: int = 5_000
    ingest_rate_per_sec: float = 5_000.0
    ingest_burst: float = 10_000.0

    # ---- 后台任务节奏 ----
    eval_interval_ms: int = 10_000
    dispatch_interval_ms: int = 1_000
    compact_interval_ms: int = 10_000
    worker_enabled: bool = True
    # 单条通知最大重试间隔
    notify_max_backoff_ms: int = 60_000
    notify_lease_ms: int = 30_000

    # ---- 安全 ----
    tokens: list[Token] = field(default_factory=list)

    # ---- 其它 ----
    demo_channel_enabled: bool = True
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        # 直接构造 Settings 时也要有可用令牌；生产用环境变量覆盖
        if not self.tokens:
            self.tokens = _tokens_from_env()

    @property
    def db_path(self) -> Path:
        return self.data_dir / self.db_name

    @classmethod
    def from_env(cls) -> "Settings":
        settings = cls()
        settings.data_dir = Path(os.environ.get("VIGIL_DATA_DIR", "data"))
        settings.block_window_ms = _int("VIGIL_BLOCK_WINDOW_MS", settings.block_window_ms, 1_000)
        settings.seal_delay_ms = _int("VIGIL_SEAL_DELAY_MS", settings.seal_delay_ms, 0)
        settings.raw_retention_ms = _int("VIGIL_RAW_RETENTION_MS", settings.raw_retention_ms, 60_000)
        settings.rollup_retention_ms = _int(
            "VIGIL_ROLLUP_RETENTION_MS", settings.rollup_retention_ms, 60_000
        )
        settings.max_query_series = _int("VIGIL_MAX_QUERY_SERIES", settings.max_query_series, 1)
        settings.lookback_ms = _int("VIGIL_LOOKBACK_MS", settings.lookback_ms, 1_000)
        settings.read_concurrency = _int("VIGIL_READ_CONCURRENCY", settings.read_concurrency, 1)
        settings.read_concurrency = _int("VIGIL_READ_CONCURRENCY", settings.read_concurrency, 1)
        settings.max_samples_per_batch = _int(
            "VIGIL_MAX_SAMPLES_PER_BATCH", settings.max_samples_per_batch, 1
        )
        settings.ingest_rate_per_sec = _float(
            "VIGIL_INGEST_RATE", settings.ingest_rate_per_sec
        )
        settings.ingest_burst = _float("VIGIL_INGEST_BURST", settings.ingest_burst)
        settings.eval_interval_ms = _int("VIGIL_EVAL_INTERVAL_MS", settings.eval_interval_ms, 500)
        settings.dispatch_interval_ms = _int(
            "VIGIL_DISPATCH_INTERVAL_MS", settings.dispatch_interval_ms, 200
        )
        settings.compact_interval_ms = _int(
            "VIGIL_COMPACT_INTERVAL_MS", settings.compact_interval_ms, 1_000
        )
        settings.worker_enabled = _bool("VIGIL_WORKER_ENABLED", settings.worker_enabled)
        settings.demo_channel_enabled = _bool(
            "VIGIL_DEMO_CHANNEL", settings.demo_channel_enabled
        )
        settings.tokens = _tokens_from_env()
        return settings


def _tokens_from_env() -> list[Token]:
    mapping = [
        ("VIGIL_TOKEN_ADMIN", "admin", "admin", "dev-admin-token"),
        ("VIGIL_TOKEN_OPERATOR", "operator", "operator", "dev-operator-token"),
        ("VIGIL_TOKEN_VIEWER", "viewer", "viewer", "dev-viewer-token"),
        ("VIGIL_TOKEN_AGENT", "agent", "agent", "dev-agent-token"),
    ]
    tokens: list[Token] = []
    for env_name, actor, role, default in mapping:
        value = os.environ.get(env_name) or default
        tokens.append(Token(value=value, actor=actor, role=role))
    return tokens


def scopes_for(role: str) -> set[str]:
    return ROLE_SCOPES.get(role, set())
