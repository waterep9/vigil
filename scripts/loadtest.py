#!/usr/bin/env python
"""基础压测：写入吞吐与查询延迟。

用法：
    python scripts/loadtest.py --base http://127.0.0.1:8080 --token dev-admin-token \
        --duration 20 --concurrency 8 --series 50 --batch 200

只依赖 httpx，不改服务端配置。写入阶段统计成功/Rate Limited 比例与延迟分位；
查询阶段复用同一批数据，测 range 查询在并发下的表现。
"""

from __future__ import annotations

import argparse
import json
import statistics
import threading
import time
import uuid
from dataclasses import dataclass, field

import httpx


@dataclass
class Phase:
    name: str
    latencies: list[float] = field(default_factory=list)
    ok: int = 0
    limited: int = 0
    failed: int = 0
    errors: dict[str, int] = field(default_factory=dict)
    wall_ms: float = 0.0

    def record(self, elapsed_ms: float, status: int, detail: str = "") -> None:
        self.latencies.append(elapsed_ms)
        if status == 429:
            self.limited += 1
        elif 200 <= status < 300:
            self.ok += 1
        else:
            self.failed += 1
            key = f"{status}:{detail[:80]}"
            self.errors[key] = self.errors.get(key, 0) + 1

    def summary(self) -> dict:
        lat = sorted(self.latencies)

        def pct(p: float) -> float:
            idx = min(len(lat) - 1, max(0, int(round(p / 100 * len(lat) + 0.5)) - 1))
            return round(lat[idx], 2) if lat else 0.0

        seconds = self.wall_ms / 1000 or 1
        return {
            "phase": self.name,
            "requests": len(lat),
            "ok": self.ok,
            "rate_limited": self.limited,
            "failed": self.failed,
            "rps": round((self.ok + self.limited) / seconds, 1),
            "p50_ms": pct(50),
            "p95_ms": pct(95),
            "p99_ms": pct(99),
            "max_ms": round(lat[-1], 2) if lat else 0.0,
            "mean_ms": round(statistics.fmean(lat), 2) if lat else 0.0,
            "errors": self.errors,
        }


def run_phase(name, duration, concurrency, worker) -> Phase:
    phase = Phase(name=name)
    start = threading.Barrier(concurrency + 1)
    deadline = time.perf_counter() + duration
    lock = threading.Lock()

    def wrap(index: int) -> None:
        client = httpx.Client(base_url=BASE, timeout=30.0, headers={"X-API-Token": TOKEN})
        start.wait()
        while time.perf_counter() < deadline:
            began = time.perf_counter()
            try:
                status, detail = worker(client, index)
            except Exception as exc:  # 连接层错误也要计入
                status, detail = 599, str(exc)
            elapsed = (time.perf_counter() - began) * 1000
            with lock:
                phase.record(elapsed, status, detail)
        client.close()

    threads = [threading.Thread(target=wrap, args=(i,), daemon=True) for i in range(concurrency)]
    for thread in threads:
        thread.start()
    began = time.perf_counter()
    start.wait()
    for thread in threads:
        thread.join()
    phase.wall_ms = (time.perf_counter() - began) * 1000
    return phase


BASE = "http://127.0.0.1:8080"
TOKEN = "dev-admin-token"


def main() -> int:
    global BASE, TOKEN
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default=BASE)
    parser.add_argument("--token", default=TOKEN)
    parser.add_argument("--duration", type=float, default=15)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--series", type=int, default=50)
    parser.add_argument("--batch", type=int, default=200)
    parser.add_argument("--samples-per-series", type=int, default=1,
                        help="每批次每个序列写几个点（真实采集一般是 1）")
    parser.add_argument("--interval-ms", type=int, default=15_000,
                        help="采集间隔：同一间隔内的重复写入会按 (series, ts) 幂等覆盖")
    parser.add_argument("--query-concurrency", type=int, default=8)
    args = parser.parse_args()
    BASE, TOKEN = args.base.rstrip("/"), args.token

    services = [f"svc-{i:02d}" for i in range(args.series)]
    sps = max(1, args.samples_per_series)
    per_series = sps if args.samples_per_series > 1 else max(1, args.batch // max(1, len(services)))

    counter = {"value": 1000.0}
    counter_lock = threading.Lock()

    def ingest_worker(client: httpx.Client, index: int):
        # 按采集间隔向下取整：同一间隔内的重复写入落到同一个 (series, ts)，走覆盖而不是新增
        now = int(time.time() * 1000)
        boundary = now - now % args.interval_ms
        samples = []
        with counter_lock:
            base_value = counter["value"]
            counter["value"] += per_series
        for offset, service in enumerate(services):
            for step in range(per_series):
                samples.append(
                    {
                        "metric": "load_requests_total",
                        "labels": {"service": service, "zone": f"z{offset % 3}"},
                        "value": base_value + step,
                        "ts": boundary - step * args.interval_ms,
                    }
                )
        response = client.post(
            "/api/v1/ingest",
            json={"batch_id": uuid.uuid4().hex, "samples": samples},
        )
        detail = "" if response.status_code < 400 else response.text[:120]
        return response.status_code, detail

    def query_worker(client: httpx.Client, index: int):
        now = int(time.time() * 1000)
        expressions = [
            'sum(rate(load_requests_total[1m]))',
            'avg by (zone) (load_requests_total)',
            'topk(5, load_requests_total)',
        ]
        response = client.get(
            "/api/v1/query_range",
            params={
                "query": expressions[index % len(expressions)],
                "start": now - 300_000,
                "end": now,
                "step": 15_000,
            },
        )
        detail = "" if response.status_code < 400 else response.text[:120]
        return response.status_code, detail

    print(f"目标 {BASE} | 写入 {args.concurrency} 并发 / {args.duration}s / 每批 {args.batch} 样本")
    warm = httpx.get(f"{BASE}/api/v1/healthz", timeout=5)
    warm.raise_for_status()

    write_phase = run_phase(
        "ingest", args.duration, args.concurrency, ingest_worker
    )
    query_phase = run_phase(
        "query_range", max(args.duration / 2, 5), args.query_concurrency, query_worker
    )

    overview = httpx.get(
        f"{BASE}/api/v1/overview", headers={"X-API-Token": TOKEN}, timeout=10
    ).json()

    result = {
        "write": write_phase.summary(),
        "query": query_phase.summary(),
        "storage": overview["storage"],
        "accepted_samples": overview["ingest"]["samples"],
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if write_phase.failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
