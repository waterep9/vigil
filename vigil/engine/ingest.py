"""写入管线：校验 → 限流 → 幂等 → 序列登记 → 样本落库。

三个容易被忽略但生产上必须有的点：

1. **幂等**：采集端重试是常态。``batch_id`` 先落库占位（主键冲突即重复），
   同一批次只会被处理一次，返回 ``duplicate=true`` 而不是重复计数。
2. **限流**：按 actor 做令牌桶，防止某个 agent 打满写入把整库拖慢。
   被限流时返回 429 + ``Retry-After``，采集端自己退避。
3. **拒绝而非截断**：非法指标名、NaN/Inf、超出保留期或过于超前的样本逐条拒绝，
   并在响应里给出索引和原因——静默丢弃会让采集端永远发现不了自己发错了。
"""

from __future__ import annotations

import math
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Sequence

from ..config import Settings
from ..domain import labels as L
from ..storage.db import Database
from ..storage.samples import SampleStore
from ..storage.series import SeriesStore
from .stats import Counters


class IngestRejected(Exception):
    def __init__(self, message: str, *, status: int = 400, retry_after: int | None = None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


class TokenBucket:
    """线程安全令牌桶；按 key（actor/IP）分桶。"""

    def __init__(self, rate_per_sec: float, burst: float):
        self.rate = max(rate_per_sec, 0.001)
        self.burst = max(burst, 1.0)
        self._buckets: dict[str, tuple[float, float]] = {}
        self._lock = threading.Lock()

    def take(self, key: str, amount: int, now: float) -> tuple[bool, float]:
        with self._lock:
            tokens, last = self._buckets.get(key, (self.burst, now))
            tokens = min(self.burst, tokens + (now - last) * self.rate)
            if tokens >= amount:
                self._buckets[key] = (tokens - amount, now)
                return True, 0.0
            self._buckets[key] = (tokens, now)
            missing = amount - tokens
            return False, round(missing / self.rate, 3)


@dataclass
class IngestResult:
    accepted: int = 0
    rejected: list[dict[str, Any]] = field(default_factory=list)
    series_created: int = 0
    duplicate: bool = False
    batch_id: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "accepted": self.accepted,
            "rejected": self.rejected,
            "rejected_count": len(self.rejected),
            "series_created": self.series_created,
            "duplicate": self.duplicate,
        }


class IngestService:
    def __init__(
        self,
        *,
        db: Database,
        series: SeriesStore,
        samples: SampleStore,
        settings: Settings,
        counters: Counters,
    ):
        self.db = db
        self.series = series
        self.samples = samples
        self.settings = settings
        self.counters = counters
        self.bucket = TokenBucket(settings.ingest_rate_per_sec, settings.ingest_burst)

    def ingest(
        self,
        *,
        actor: str,
        payload: Sequence[dict],
        batch_id: str | None,
        now: int,
    ) -> IngestResult:
        batch_id = batch_id or uuid.uuid4().hex
        if len(payload) > self.settings.max_samples_per_batch:
            raise IngestRejected(
                f"单批次样本数 {len(payload)} 超过上限 "
                f"{self.settings.max_samples_per_batch}，请拆分批次",
                status=413,
            )

        if self._batch_seen(batch_id):
            self.counters.inc("ingest_batches_duplicate_total")
            row = self.db.query_one(
                "SELECT series_count, sample_count FROM ingest_batches WHERE batch_id = ?",
                (batch_id,),
            )
            return IngestResult(
                accepted=int(row["sample_count"]) if row else 0,
                series_created=int(row["series_count"]) if row else 0,
                duplicate=True,
                batch_id=batch_id,
            )

        allowed, wait = self.bucket.take(actor, max(len(payload), 1), time.monotonic())
        if not allowed:
            self.counters.inc("ingest_rate_limited_total")
            raise IngestRejected(
                f"写入速率超限，请在 {wait:.2f}s 后重试",
                status=429,
                retry_after=max(1, int(math.ceil(wait))),
            )

        if not self._claim_batch(batch_id, actor, now):
            self.counters.inc("ingest_batches_duplicate_total")
            return IngestResult(duplicate=True, batch_id=batch_id)

        result = IngestResult(batch_id=batch_id)
        parsed: list[tuple[int, L.Labels, float, int, str]] = []
        for index, item in enumerate(payload):
            try:
                labels, value, ts = self._parse_sample(item, now)
            except IngestRejected as exc:
                result.rejected.append({"index": index, "reason": str(exc)})
                continue
            parsed.append((index, labels, value, ts, L.label_key(labels)))

        # 整批只登记一次序列（一个写事务），避免"一序列一提交"的写放大
        resolved = self.series.ensure_many(
            [item[1] for item in parsed], now, limit=self.settings.max_series
        )
        result.series_created = sum(1 for _sid, created in resolved.values() if created)

        rows: list[tuple[int, int, float]] = []
        for index, labels, value, ts, key in parsed:
            entry = resolved.get(key)
            if entry is None:
                result.rejected.append(
                    {
                        "index": index,
                        "reason": f"序列基数已达上限 {self.settings.max_series}，拒绝新序列",
                    }
                )
                continue
            rows.append((entry[0], ts, value))

        def finalize(conn) -> None:
            conn.execute(
                "UPDATE ingest_batches SET series_count = ?, sample_count = ? WHERE batch_id = ?",
                (result.series_created, len(rows), batch_id),
            )

        if rows:
            self.samples.write_batch(rows, on_commit=finalize)
        else:
            finalize(self.db.conn)
        result.accepted = len(rows)

        self.counters.inc("ingest_samples_total", result.accepted)
        self.counters.inc("ingest_rejected_total", len(result.rejected))
        self.counters.inc("ingest_batches_total")
        return result

    # ------------------------------------------------------------------ helper
    def _parse_sample(self, item: dict, now: int) -> tuple[L.Labels, float, int]:
        if not isinstance(item, dict):
            raise IngestRejected("样本必须是对象")
        metric = item.get("metric")
        if not isinstance(metric, str) or not metric:
            raise IngestRejected("缺少 metric 字段")
        raw_labels = item.get("labels") or {}
        if not isinstance(raw_labels, dict):
            raise IngestRejected("labels 必须是对象")
        try:
            labels = L.make_labels(metric, {str(k): str(v) for k, v in raw_labels.items()})
        except L.InvalidLabels as exc:
            raise IngestRejected(str(exc)) from exc

        value = item.get("value")
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise IngestRejected("value 必须是数字")
        value = float(value)
        if math.isnan(value) or math.isinf(value):
            raise IngestRejected("value 不能是 NaN/Inf")

        ts = item.get("ts", now)
        if not isinstance(ts, int) or isinstance(ts, bool):
            raise IngestRejected("ts 必须是毫秒时间戳（整数）")
        if ts > now + self.settings.max_future_skew_ms:
            raise IngestRejected("ts 过于超前，疑似时钟不同步")
        if ts < now - self.settings.raw_retention_ms:
            raise IngestRejected("ts 超出原始数据保留期，已拒绝写入")
        return labels, value, ts

    def _batch_seen(self, batch_id: str) -> bool:
        row = self.db.query_one(
            "SELECT batch_id FROM ingest_batches WHERE batch_id = ?", (batch_id,)
        )
        return row is not None

    def _claim_batch(self, batch_id: str, actor: str, now: int) -> bool:
        with self.db.tx() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO ingest_batches(batch_id, token_actor, series_count, "
                "sample_count, received_at) VALUES(?,?,0,0,?)",
                (batch_id, actor, now),
            )
            return cur.rowcount == 1
