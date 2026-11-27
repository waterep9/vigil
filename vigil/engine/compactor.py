"""冷数据封存与保留期清理。

为什么用租约而不是"只在单进程里跑"
--------------------------------
封存是 O(样本数) 的重活，一旦多副本部署（哪怕只是 uvicorn --workers 2），
两个进程同时封存同一批样本会互相覆盖甚至丢数据。这里用主库里的 ``leases`` 表
做互斥：条件 UPDATE 抢到 owner 的进程才执行，其余直接跳过本轮，下一轮再来。
"""

from __future__ import annotations

from ..config import Settings
from ..storage.audit import LeaseStore
from ..storage.db import Database
from ..storage.samples import SampleStore
from .stats import Counters


class Compactor:
    def __init__(
        self,
        *,
        db: Database,
        samples: SampleStore,
        leases: LeaseStore,
        settings: Settings,
        counters: Counters,
    ):
        self.db = db
        self.samples = samples
        self.leases = leases
        self.settings = settings
        self.counters = counters

    def run_once(self, now: int) -> dict:
        owner = self.leases.acquire("compactor", ttl_ms=60_000, now=now)
        if owner is None:
            self.counters.inc("compaction_skipped_total")
            return {"skipped": True, "reason": "lease_held"}

        try:
            report = self.samples.compact(now, self.settings.seal_delay_ms)
            batches = self.samples.purge(
                now, self.settings.raw_retention_ms, self.settings.rollup_retention_ms
            )
            self.counters.inc("compaction_runs_total")
            self.counters.inc("blocks_sealed_total", report.sealed_blocks)
            self.counters.inc("samples_sealed_total", report.sealed_samples)
            # checkpoint 放在后台做，避免污染写入路径的延迟
            self.db.checkpoint()
            # checkpoint 放在后台做，避免污染写入路径的延迟
            self.db.checkpoint()
            payload = report.as_dict()
            payload["purge_batches"] = batches
            payload["skipped"] = False
            return payload
        finally:
            self.leases.release("compactor", owner)
