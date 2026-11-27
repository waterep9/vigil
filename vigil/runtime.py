"""运行时装配：把存储、引擎、后台任务与 API 串起来。

后台只有一条线程（而不是三条），按到期时间轮询三类任务：
评估（默认 10s）、通知投递（1s）、封存（10s）。这样做的理由是
三类任务都很短，一条线程足以避免 SQLite 写竞争，也便于在测试里用可控时钟
逐个 ``tick_*`` 精确推进，而不用 sleep。
"""

from __future__ import annotations

import logging
import threading
from typing import Any

from .config import Settings
from .engine.compactor import Compactor
from .engine.dispatcher import NotificationDispatcher, Sender
from .engine.evaluator import QueryEngine
from .engine.ingest import IngestService
from .engine.rules import RuleEvaluator
from .engine.stats import Counters, SystemClock
from .storage.alerts import AlertStore
from .storage.audit import AuditStore, LeaseStore
from .storage.db import Database
from .storage.notify import NotifyStore
from .storage.rules import RuleStore
from .storage.samples import SampleStore
from .storage.series import SeriesStore
from .storage.silences import SilenceStore

log = logging.getLogger("vigil")


class Runtime:
    def __init__(
        self,
        settings: Settings | None = None,
        *,
        clock: Any | None = None,
        sender: Sender | None = None,
    ):
        self.settings = settings or Settings.from_env()
        self.clock = clock or SystemClock()
        self.counters = Counters()
        self.db = Database(self.settings.db_path)

        self.series = SeriesStore(self.db)
        self.samples = SampleStore(
            self.db, self.settings.block_window_ms, self.settings.read_concurrency
        )
        self.rules_store = RuleStore(self.db)
        self.alerts = AlertStore(self.db)
        self.notify = NotifyStore(self.db)
        self.silences = SilenceStore(self.db)
        self.audit = AuditStore(self.db)
        self.leases = LeaseStore(self.db)

        self.query = QueryEngine(
            self.series,
            self.samples,
            lookback_ms=self.settings.lookback_ms,
            max_series=self.settings.max_query_series,
            max_points=self.settings.max_query_points,
        )
        self.ingest = IngestService(
            db=self.db,
            series=self.series,
            samples=self.samples,
            settings=self.settings,
            counters=self.counters,
        )
        self.evaluator = RuleEvaluator(
            rules=self.rules_store,
            alerts=self.alerts,
            notify=self.notify,
            silences=self.silences,
            query=self.query,
            settings=self.settings,
            counters=self.counters,
        )
        self.dispatcher = NotificationDispatcher(
            store=self.notify,
            settings=self.settings,
            counters=self.counters,
            sender=sender,
        )
        self.compactor = Compactor(
            db=self.db,
            samples=self.samples,
            leases=self.leases,
            settings=self.settings,
            counters=self.counters,
        )

        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._last_eval = 0
        self._last_dispatch = 0
        self._last_compact = 0

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        if self._thread is not None or not self.settings.worker_enabled:
            return
        self._stop.clear()
        now = self.clock.now_ms()
        self._last_eval = self._last_dispatch = self._last_compact = now
        self._thread = threading.Thread(target=self._loop, name="vigil-worker", daemon=True)
        self._thread.start()
        log.info("后台任务已启动 eval=%sms dispatch=%sms compact=%sms",
                 self.settings.eval_interval_ms, self.settings.dispatch_interval_ms,
                 self.settings.compact_interval_ms)

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def close(self) -> None:
        self.stop()
        self.db.close()

    def _loop(self) -> None:
        while not self._stop.is_set():
            now = self.clock.now_ms()
            try:
                if now - self._last_eval >= self.settings.eval_interval_ms:
                    self._last_eval = now
                    self.tick_evaluate(now)
                if now - self._last_dispatch >= self.settings.dispatch_interval_ms:
                    self._last_dispatch = now
                    self.tick_dispatch(now)
                if now - self._last_compact >= self.settings.compact_interval_ms:
                    self._last_compact = now
                    self.tick_compact(now)
            except Exception:  # pragma: no cover - 后台线程保命
                log.exception("后台任务异常，跳过本轮")
            self._stop.wait(0.2)

    # ---------------------------------------------------------------------- ticks
    def tick_evaluate(self, now: int | None = None) -> list[dict]:
        at = now if now is not None else self.clock.now_ms()
        return [outcome.as_dict() for outcome in self.evaluator.evaluate_all(at)]

    def tick_dispatch(self, now: int | None = None) -> dict:
        at = now if now is not None else self.clock.now_ms()
        return self.dispatcher.dispatch_due(at)

    def tick_compact(self, now: int | None = None) -> dict:
        at = now if now is not None else self.clock.now_ms()
        return self.compactor.run_once(at)

    # -------------------------------------------------------------------- views
    def self_metrics(self) -> dict:
        return {
            "series": self.series.count(),
            "storage": self.samples.stats(),
            "alerts": self.alerts.count_by_state(),
            "notifications": self.notify.stats(),
            "rules": len(self.rules_store.list()),
            "counters": {k: round(v, 3) for k, v in self.counters.snapshot().items()},
            "uptime_ms": self.clock.now_ms() - self.counters.started_at,
        }

    def self_metrics_text(self) -> str:
        """Prometheus 文本格式：这个服务自己也能被自己监控（自举）。"""
        stats = self.self_metrics()
        lines: list[str] = []

        def gauge(name: str, value: float, help_text: str = "") -> None:
            if help_text:
                lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} gauge")
            lines.append(f"{name} {value}")

        gauge("vigil_series_total", stats["series"], "已登记的序列数")
        gauge("vigil_head_samples", stats["storage"]["head_samples"])
        gauge("vigil_block_total", stats["storage"]["blocks"])
        gauge("vigil_block_compression_ratio", stats["storage"]["compression_ratio"])
        gauge("vigil_rollup_rows", stats["storage"]["rollup_rows"])
        gauge("vigil_rules_total", stats["rules"])
        for state, count in stats["alerts"].items():
            gauge(f'vigil_alerts{{state="{state}"}}', count)
        for status, count in stats["notifications"].items():
            if status == "oldest_queued_at":
                continue
            gauge(f'vigil_notifications{{status="{status}"}}', count)
        for name, value in sorted(stats["counters"].items()):
            lines.append(f"# TYPE vigil_{name} counter")
            lines.append(f"vigil_{name} {value}")
        return "\n".join(lines) + "\n"

    def overview(self) -> dict:
        storage = self.samples.stats()
        counters = self.counters.snapshot()
        return {
            "series": self.series.count(),
            "metrics": self.series.metric_names()[:50],
            "rules": len(self.rules_store.list()),
            "enabled_rules": len(self.rules_store.list(enabled_only=True)),
            "alerts": self.alerts.count_by_state(),
            "channels": [c.as_dict() for c in self.notify.list_channels()],
            "notifications": self.notify.stats(),
            "storage": storage,
            "ingest": {
                "samples": int(counters.get("ingest_samples_total", 0)),
                "rejected": int(counters.get("ingest_rejected_total", 0)),
                "batches": int(counters.get("ingest_batches_total", 0)),
                "rate_limited": int(counters.get("ingest_rate_limited_total", 0)),
            },
            "recent_events": self.alerts.recent_events(20),
            "silences": [s.as_dict(self.clock.now_ms()) for s in self.silences.list()],
            "now": self.clock.now_ms(),
        }
