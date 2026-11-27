"""进程内计数器与时钟。

延迟敏感路径（ingest、query）不额外写库来统计，只在内存里累加；
需要持久化的统计（序列数、block 压缩率、通知队列深度）由存储层实时 SQL 汇总。
这样每次写入只有一次事务，不会为了"可观测性"再翻倍放大写放大。
"""

from __future__ import annotations

import threading
import time
from collections import defaultdict


class Counters:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: dict[str, float] = defaultdict(float)
        self._started_at = int(time.time() * 1000)

    def inc(self, name: str, value: float = 1.0) -> None:
        with self._lock:
            self._values[name] += value

    def get(self, name: str) -> float:
        with self._lock:
            return self._values.get(name, 0.0)

    def snapshot(self) -> dict[str, float]:
        with self._lock:
            return dict(self._values)

    @property
    def started_at(self) -> int:
        return self._started_at


class SystemClock:
    def now_ms(self) -> int:
        return int(time.time() * 1000)


class ManualClock:
    """测试用可控时钟：让 for-duration、退避重试、封存窗口都可确定性验证。"""

    def __init__(self, start_ms: int = 1_700_000_000_000):
        self._now = int(start_ms)

    def now_ms(self) -> int:
        return self._now

    def advance(self, ms: int) -> int:
        self._now += int(ms)
        return self._now

    def set(self, ms: int) -> None:
        self._now = int(ms)
