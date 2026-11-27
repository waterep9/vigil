"""SQLite 访问层。

* 每线程一个连接（``check_same_thread=False`` 只是保险），避免每次请求重开连接
  —— 在 Windows 上每次连接 + PRAGMA 的开销足以让写入 p50 翻几十倍；
* ``journal_mode=WAL`` 只在初始化建表时设置一次，避免每次连接触发元数据写；
* 写事务显式 ``BEGIN IMMEDIATE``，配合 ``busy_timeout`` 把并发写线性化，
  比默认的延迟事务更不容易出现 "database is locked" 升级失败。
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Sequence

SCHEMA = """
CREATE TABLE IF NOT EXISTS series (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    metric       TEXT    NOT NULL,
    labels       TEXT    NOT NULL,          -- JSON: 不含 __name__ 的标签
    label_key    TEXT    NOT NULL UNIQUE,   -- 规范化标签串，series 唯一键
    fingerprint  TEXT    NOT NULL,
    created_at   INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_series_metric ON series(metric);

-- 倒排索引：posting(name, value) -> series_id 列表
CREATE TABLE IF NOT EXISTS postings (
    name      TEXT    NOT NULL,
    value     TEXT    NOT NULL,
    series_id INTEGER NOT NULL,
    PRIMARY KEY (name, value, series_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_postings_series ON postings(series_id);

-- 可写 head：最近样本按行存储，主键去重（同 ts 后写覆盖）
CREATE TABLE IF NOT EXISTS samples (
    series_id INTEGER NOT NULL,
    ts        INTEGER NOT NULL,
    value     REAL    NOT NULL,
    PRIMARY KEY (series_id, ts)
) WITHOUT ROWID;

-- 不可变 block：一小时/五分钟窗口内的样本压缩为单行
CREATE TABLE IF NOT EXISTS blocks (
    series_id     INTEGER NOT NULL,
    block_start   INTEGER NOT NULL,
    sample_count  INTEGER NOT NULL,
    encoding      TEXT    NOT NULL,
    payload       BLOB    NOT NULL,
    raw_bytes     INTEGER NOT NULL,
    payload_bytes INTEGER NOT NULL,
    created_at    INTEGER NOT NULL,
    PRIMARY KEY (series_id, block_start)
) WITHOUT ROWID;

-- 下采样物化结果：查询步长 >= 300s 且区间已封存时直接命中
CREATE TABLE IF NOT EXISTS rollups (
    series_id  INTEGER NOT NULL,
    step       INTEGER NOT NULL,
    bucket_ts  INTEGER NOT NULL,
    sample_cnt INTEGER NOT NULL,
    val_sum    REAL    NOT NULL,
    val_min    REAL    NOT NULL,
    val_max    REAL    NOT NULL,
    val_last   REAL    NOT NULL,
    PRIMARY KEY (series_id, step, bucket_ts)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS rules (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT    NOT NULL UNIQUE,
    expression   TEXT    NOT NULL,
    for_ms       INTEGER NOT NULL DEFAULT 0,
    severity     TEXT    NOT NULL DEFAULT 'warning',
    group_name   TEXT    NOT NULL DEFAULT 'default',
    summary      TEXT    NOT NULL DEFAULT '',
    description  TEXT    NOT NULL DEFAULT '',
    enabled      INTEGER NOT NULL DEFAULT 1,
    version      INTEGER NOT NULL DEFAULT 1,
    last_eval_at INTEGER,
    last_error   TEXT,
    eval_ms      REAL,
    created_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS alerts (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id      INTEGER NOT NULL,
    fingerprint  TEXT    NOT NULL,
    state        TEXT    NOT NULL,
    labels       TEXT    NOT NULL,
    value        REAL,
    active_at    INTEGER NOT NULL,
    fired_at     INTEGER,
    resolved_at  INTEGER,
    last_eval_at INTEGER NOT NULL,
    notify_count INTEGER NOT NULL DEFAULT 0,
    ack_at       INTEGER,
    ack_by       TEXT,
    UNIQUE (rule_id, fingerprint)
);
CREATE INDEX IF NOT EXISTS idx_alerts_state ON alerts(state);

CREATE TABLE IF NOT EXISTS alert_events (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_id INTEGER,
    rule_id  INTEGER,
    type     TEXT    NOT NULL,
    at       INTEGER NOT NULL,
    value    REAL,
    detail   TEXT
);
CREATE INDEX IF NOT EXISTS idx_alert_events_at ON alert_events(at);

CREATE TABLE IF NOT EXISTS channels (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT    NOT NULL UNIQUE,
    kind         TEXT    NOT NULL,
    url          TEXT    NOT NULL DEFAULT '',
    enabled      INTEGER NOT NULL DEFAULT 1,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    created_at   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS notifications (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key      TEXT    NOT NULL UNIQUE,
    alert_id       INTEGER,
    rule_id        INTEGER,
    channel_id     INTEGER NOT NULL,
    state          TEXT    NOT NULL,
    payload        TEXT    NOT NULL,
    status         TEXT    NOT NULL DEFAULT 'queued',
    attempts       INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    lease_until    INTEGER,
    last_error     TEXT,
    suppressed     TEXT,
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL,
    delivered_at   INTEGER
);
CREATE INDEX IF NOT EXISTS idx_notifications_due
    ON notifications(status, next_attempt_at);

CREATE TABLE IF NOT EXISTS silences (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    matchers   TEXT    NOT NULL,
    starts_at  INTEGER NOT NULL,
    ends_at    INTEGER NOT NULL,
    created_by TEXT    NOT NULL DEFAULT '',
    comment    TEXT    NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ingest_batches (
    batch_id     TEXT PRIMARY KEY,
    token_actor  TEXT,
    series_count INTEGER NOT NULL,
    sample_count INTEGER NOT NULL,
    received_at  INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS audit_log (
    id     INTEGER PRIMARY KEY AUTOINCREMENT,
    at     INTEGER NOT NULL,
    actor  TEXT    NOT NULL,
    role   TEXT    NOT NULL,
    action TEXT    NOT NULL,
    target TEXT    NOT NULL,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_audit_at ON audit_log(at);

-- 后台任务的互斥租约（压测多进程/多线程时不重复封存同一 block）
CREATE TABLE IF NOT EXISTS leases (
    name       TEXT PRIMARY KEY,
    owner      TEXT NOT NULL,
    expires_at INTEGER NOT NULL
) WITHOUT ROWID;

-- demo 通道的落点：本地验证通知链路，不依赖外部 webhook
CREATE TABLE IF NOT EXISTS demo_deliveries (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id  INTEGER,
    payload     TEXT NOT NULL,
    received_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;
"""


class Database:
    def __init__(self, path: str | Path, *, init: bool = True):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self._all_conns: list[sqlite3.Connection] = []
        self._lock = threading.Lock()
        if init:
            self.init_schema()

    # ---------------------------------------------------------------- connect
    def _new_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path, timeout=15.0, check_same_thread=False, isolation_level=None
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=15000")
        conn.execute("PRAGMA foreign_keys=ON")
        with self._lock:
            self._all_conns.append(conn)
        return conn

    @property
    def conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._new_conn()
            self._local.conn = conn
        return conn

    def init_schema(self) -> None:
        conn = self.conn
        if self.path != ":memory:":
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            # 关掉自动 checkpoint：它发生在 COMMIT 里、会等所有读者退出，
            # 高写入下表现为周期性 p99 尖刺。改由 compactor 在后台按需 checkpoint。
            conn.execute("PRAGMA wal_autocheckpoint=0")
        conn.executescript(SCHEMA)

    def checkpoint(self) -> None:
        try:
            self.conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        except sqlite3.Error:  # pragma: no cover - 有读者时 checkpoint 会被跳过
            pass

    # ------------------------------------------------------------------ query
    def execute(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Cursor:
        return self.conn.execute(sql, params)

    def executemany(self, sql: str, seq: Sequence[Sequence[Any]]) -> None:
        self.conn.executemany(sql, seq)

    def query_all(self, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
        return list(self.conn.execute(sql, params).fetchall())

    def query_one(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Row | None:
        return self.conn.execute(sql, params).fetchone()

    def scalar(self, sql: str, params: Sequence[Any] = (), default: Any = None) -> Any:
        row = self.query_one(sql, params)
        if row is None:
            return default
        value = row[0]
        return default if value is None else value

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        conn = self.conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except Exception:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")

    def close(self) -> None:
        with self._lock:
            conns, self._all_conns = self._all_conns, []
        for conn in conns:
            try:
                conn.close()
            except sqlite3.Error:  # pragma: no cover
                pass
        self._local = threading.local()

    # ------------------------------------------------------------------- meta
    def get_meta(self, key: str, default: str | None = None) -> str | None:
        row = self.query_one("SELECT value FROM meta WHERE key = ?", (key,))
        return default if row is None else str(row["value"])
