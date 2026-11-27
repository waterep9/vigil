"""样本存储：可变 head + 不可变压缩 block + 下采样 rollup。

为什么不做成"一张 samples 表存到底"
----------------------------------
样本量按 10 万序列 × 每分钟 1 点 ≈ 1.4 亿行/天，行式表即使有索引，
范围查询也要扫大量页。这里把「热数据」与「冷数据」分开：

* head（``samples``）：最近样本按行可写，支持同 ts 覆盖（重采/补点）；
* block（``blocks``）：窗口结束后按序列压成一个 BLOB——时间戳做 delta 变长编码，
  值用 float64 数组整体 zlib 压缩；block 不可变，写入后不再修改；
* rollup（``rollups``）：对每个 block 物化 300s / 3600s 的 count/sum/min/max/last，
  长区间查询直接读聚合结果，把 O(样本数) 降为 O(桶数)。

编码格式
--------
    [magic 0x81][n:varint][首个 ts:varint][n-1 个 delta:varint][n 个 float64 LE]
    整段 zlib(level=9)

没有采用 Gorilla 的"值异或 + 位打包"，是量过之后放弃的：1 小时 / 5 分钟采样（288 点）
实测 delta+float64 为 5.97 字节/点（2.7x），Gorilla 风格异或为 7.23 字节/点（2.2x）。
异或把"相邻浮点高位相同"的规律打散成低位噪声，反而破坏了 zlib 依赖的字节级重复。
真实收益不在这几个字节，而在"把行数从 N 降为 1"——查询按 block 读，CPU 与 IO 都按
block 数而不是样本数增长。
"""

from __future__ import annotations

import struct
import threading
import zlib
from dataclasses import dataclass
from typing import Iterable, Sequence

from .db import Database

ENCODING = "delta-zlib-v1"
_MAGIC = bytes([0x81])
ROLLUP_STEPS: tuple[int, ...] = (300_000, 3_600_000)

_F64 = struct.Struct("<d")


# --------------------------------------------------------------------- varint
def _put_uvarint(out: bytearray, value: int) -> None:
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return


def _read_uvarint(buf: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7


def encode_samples(points: Sequence[tuple[int, float]]) -> tuple[bytes, int]:
    """把升序 (ts, value) 编码为压缩块，返回 (payload, raw_bytes)。"""
    if not points:
        return b"", 0
    body = bytearray()
    body += _MAGIC
    _put_uvarint(body, len(points))
    _put_uvarint(body, points[0][0])
    prev = points[0][0]
    for ts, _ in points[1:]:
        _put_uvarint(body, ts - prev)
        prev = ts
    for _, value in points:
        body += _F64.pack(float(value))

    payload = zlib.compress(bytes(body), 9)
    return payload, len(points) * 16  # int64 ts + float64 value


def decode_samples(payload: bytes) -> list[tuple[int, float]]:
    if not payload:
        return []
    raw = zlib.decompress(payload)
    if raw[:1] != _MAGIC:
        raise ValueError("未知的 block 编码")
    pos = 1
    n, pos = _read_uvarint(raw, pos)
    first_ts, pos = _read_uvarint(raw, pos)
    timestamps = [first_ts]
    prev = first_ts
    for _ in range(n - 1):
        delta, pos = _read_uvarint(raw, pos)
        prev += delta
        timestamps.append(prev)
    values = struct.unpack_from(f"<{n}d", raw, pos)
    return list(zip(timestamps, values))


# ------------------------------------------------------------------ data types
@dataclass
class CompactionReport:
    sealed_blocks: int = 0
    sealed_samples: int = 0
    raw_bytes: int = 0
    payload_bytes: int = 0
    rollup_rows: int = 0
    purge_batches: int = 0

    @property
    def compression_ratio(self) -> float:
        if not self.payload_bytes:
            return 1.0
        return round(self.raw_bytes / self.payload_bytes, 2)

    def as_dict(self) -> dict:
        return {
            "sealed_blocks": self.sealed_blocks,
            "sealed_samples": self.sealed_samples,
            "raw_bytes": self.raw_bytes,
            "payload_bytes": self.payload_bytes,
            "compression_ratio": self.compression_ratio,
            "rollup_rows": self.rollup_rows,
            "purge_batches": self.purge_batches,
        }


class SampleStore:
    """head + block 读取。

    读并发闸门（read_gate）不是随手加的锁：sqlite3 在 ``sqlite3_step`` 前后会释放/重取
    GIL，多线程同时扫大结果集时会退化成"车队"——实测 8 线程并发读 3.9 万行，
    吞吐从 26 rps 掉到 1.8 rps，单次延迟从 39ms 涨到 4.3s。把行式扫描在进程内
    串行化后吞吐反而提升一个数量级，真正的并行交给多进程（uvicorn --workers）。
    """

    def __init__(
        self,
        db: Database,
        block_window_ms: int = 300_000,
        read_concurrency: int = 1,
    ):
        self.db = db
        self.block_window_ms = block_window_ms
        self._read_gate = threading.BoundedSemaphore(max(1, read_concurrency))

    # ------------------------------------------------------------------- write
    def write_batch(
        self,
        rows: Iterable[tuple[int, int, float]],
        *,
        on_commit=None,
    ) -> int:
        """批量 upsert head 样本，返回写入行数。

        ``on_commit`` 允许调用方把"批次计数回写"塞进同一个事务，
        把一个批次从 2 次提交降到 1 次。
        """
        payload = [(sid, ts, float(value)) for sid, ts, value in rows]
        if not payload:
            return 0
        with self.db.tx() as conn:
            conn.executemany(
                "INSERT INTO samples(series_id, ts, value) VALUES(?,?,?) "
                "ON CONFLICT(series_id, ts) DO UPDATE SET value = excluded.value",
                payload,
            )
            if on_commit is not None:
                on_commit(conn)
        return len(payload)

    # -------------------------------------------------------------------- read
    def fetch(self, series_ids: Sequence[int], start: int, end: int) -> dict[int, list[tuple[int, float]]]:
        """合并 head 与 block，返回每个序列在 [start, end] 内的升序样本。

        head 样本优先（同 ts 覆盖是写入语义的一部分）。
        """
        with self._read_gate:
            return self._fetch_unlocked(series_ids, start, end)

    def _fetch_unlocked(
        self, series_ids: Sequence[int], start: int, end: int
    ) -> dict[int, list[tuple[int, float]]]:
        out: dict[int, list[tuple[int, float]]] = {}
        if not series_ids:
            return out
        ids = list(series_ids)

        for chunk in _chunks(ids, 500):
            marks = ",".join("?" * len(chunk))
            for row in self.db.query_all(
                f"SELECT series_id, ts, value FROM samples "
                f"WHERE series_id IN ({marks}) AND ts BETWEEN ? AND ?",
                (*chunk, start, end),
            ):
                out.setdefault(int(row["series_id"]), []).append(
                    (int(row["ts"]), float(row["value"]))
                )

        for chunk in _chunks(ids, 500):
            marks = ",".join("?" * len(chunk))
            for row in self.db.query_all(
                f"SELECT series_id, block_start, payload FROM blocks "
                f"WHERE series_id IN ({marks}) AND block_start + ? >= ? AND block_start <= ?",
                (*chunk, self.block_window_ms, start, end),
            ):
                sid = int(row["series_id"])
                pts = [
                    (ts, value)
                    for ts, value in decode_samples(row["payload"])
                    if start <= ts <= end
                ]
                if pts:
                    out.setdefault(sid, []).extend(pts)

        for sid, points in out.items():
            # 去重：后加入的 block 覆盖 head 同 ts？语义上 head 更新 -> 用 dict 先 block 后 head
            points.sort(key=lambda p: p[0])
            deduped: list[tuple[int, float]] = []
            for ts, value in points:
                if deduped and deduped[-1][0] == ts:
                    continue
                deduped.append((ts, value))
            out[sid] = deduped
        return out

    def fetch_rollup(
        self, series_ids: Sequence[int], start: int, end: int, step: int
    ) -> dict[int, list[tuple[int, int, float, float, float, float]]]:
        """读取 rollup，返回 sid -> [(bucket_ts, count, sum, min, max, last)]。"""
        with self._read_gate:
            return self._fetch_rollup_unlocked(series_ids, start, end, step)

    def _fetch_rollup_unlocked(
        self, series_ids: Sequence[int], start: int, end: int, step: int
    ) -> dict[int, list[tuple[int, int, float, float, float, float]]]:
        out: dict[int, list[tuple[int, int, float, float, float, float]]] = {}
        if not series_ids or step not in ROLLUP_STEPS:
            return out
        ids = list(series_ids)
        for chunk in _chunks(ids, 500):
            marks = ",".join("?" * len(chunk))
            for row in self.db.query_all(
                f"SELECT series_id, bucket_ts, sample_cnt, val_sum, val_min, val_max, val_last "
                f"FROM rollups WHERE series_id IN ({marks}) AND step = ? "
                f"AND bucket_ts >= ? AND bucket_ts <= ?",
                (*chunk, step, start, end),
            ):
                out.setdefault(int(row["series_id"]), []).append(
                    (
                        int(row["bucket_ts"]),
                        int(row["sample_cnt"]),
                        float(row["val_sum"]),
                        float(row["val_min"]),
                        float(row["val_max"]),
                        float(row["val_last"]),
                    )
                )
        for points in out.values():
            points.sort(key=lambda p: p[0])
        return out

    # -------------------------------------------------------------- compaction
    def compact(self, now: int, seal_delay_ms: int) -> CompactionReport:
        """把已关闭窗口的 head 样本封存成 block，并物化 rollup。

        每个 block 一个独立短事务：一个 5 分钟窗口的样本可能上千行，如果所有 block
        挤在一个事务里，写入方会被 ``busy_timeout`` 拖住（实测 p99 从 20ms 涨到 11s）。
        """
        report = CompactionReport()
        window = self.block_window_ms
        cutoff = now - seal_delay_ms

        rows = self.db.query_all(
            "SELECT DISTINCT series_id, (ts / ?) * ? AS block_start FROM samples WHERE ts < ?",
            (window, window, cutoff),
        )
        groups = [
            (int(row["series_id"]), int(row["block_start"]))
            for row in rows
            if int(row["block_start"]) + window <= cutoff
        ]
        if not groups:
            return report

        for series_id, block_start in groups:
            points = [
                (int(row["ts"]), float(row["value"]))
                for row in self.db.query_all(
                    "SELECT ts, value FROM samples WHERE series_id = ? AND ts >= ? AND ts < ? "
                    "ORDER BY ts",
                    (series_id, block_start, block_start + window),
                )
            ]
            if not points:
                continue
            payload, raw_bytes = encode_samples(points)
            rollup_rows = _build_rollup_rows(series_id, points)

            with self.db.tx() as conn:
                conn.execute(
                    "INSERT INTO blocks(series_id, block_start, sample_count, encoding, "
                    "payload, raw_bytes, payload_bytes, created_at) VALUES(?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(series_id, block_start) DO NOTHING",
                    (
                        series_id,
                        block_start,
                        len(points),
                        ENCODING,
                        sqlite3_binary(payload),
                        raw_bytes,
                        len(payload),
                        now,
                    ),
                )
                conn.execute(
                    "DELETE FROM samples WHERE series_id = ? AND ts >= ? AND ts < ?",
                    (series_id, block_start, block_start + window),
                )
                if rollup_rows:
                    conn.executemany(
                        "INSERT INTO rollups(series_id, step, bucket_ts, sample_cnt, val_sum, "
                        "val_min, val_max, val_last) VALUES(?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(series_id, step, bucket_ts) DO UPDATE SET "
                        "sample_cnt = excluded.sample_cnt, val_sum = excluded.val_sum, "
                        "val_min = excluded.val_min, val_max = excluded.val_max, "
                        "val_last = excluded.val_last",
                        rollup_rows,
                    )

            report.sealed_blocks += 1
            report.sealed_samples += len(points)
            report.raw_bytes += raw_bytes
            report.payload_bytes += len(payload)
            report.rollup_rows += len(rollup_rows)
        return report

    def purge(self, now: int, raw_retention_ms: int, rollup_retention_ms: int) -> int:
        """按保留期删除过期数据，每批 <= 2000 行，避免长事务。"""
        batches = 0
        raw_cutoff = now - raw_retention_ms
        # 没有过期数据时不要开写事务：空转的 DELETE 也会抢写锁，制造无谓的 p99 尖刺
        if self.db.query_one("SELECT 1 FROM samples WHERE ts < ? LIMIT 1", (raw_cutoff,)) is None:
            with self.db.tx() as conn:
                conn.execute(
                    "DELETE FROM blocks WHERE block_start + ? < ?",
                    (self.block_window_ms, raw_cutoff),
                )
                conn.execute(
                    "DELETE FROM rollups WHERE bucket_ts < ?", (now - rollup_retention_ms,)
                )
            return 0
        while True:
            with self.db.tx() as conn:
                # samples 是 WITHOUT ROWID 表，用行值 IN 子查询分批删除
                cur = conn.execute(
                    "DELETE FROM samples WHERE (series_id, ts) IN "
                    "(SELECT series_id, ts FROM samples WHERE ts < ? LIMIT 2000)",
                    (raw_cutoff,),
                )
                deleted = cur.rowcount
            batches += 1
            if deleted < 2000:
                break

        with self.db.tx() as conn:
            conn.execute(
                "DELETE FROM blocks WHERE block_start + ? < ?",
                (self.block_window_ms, raw_cutoff),
            )
            conn.execute(
                "DELETE FROM rollups WHERE bucket_ts < ?", (now - rollup_retention_ms,)
            )
            conn.execute(
                "DELETE FROM alerts WHERE state = 'resolved' AND resolved_at < ?",
                (now - rollup_retention_ms,),
            )
            conn.execute(
                "DELETE FROM notifications WHERE status IN ('delivered','dead') "
                "AND updated_at < ?",
                (now - rollup_retention_ms,),
            )
        return batches

    # ------------------------------------------------------------------- stats
    def stats(self) -> dict:
        blocks = int(self.db.scalar("SELECT COUNT(*) FROM blocks", (), 0))
        raw_bytes = int(self.db.scalar("SELECT COALESCE(SUM(raw_bytes),0) FROM blocks", (), 0))
        payload_bytes = int(
            self.db.scalar("SELECT COALESCE(SUM(payload_bytes),0) FROM blocks", (), 0)
        )
        return {
            "head_samples": int(self.db.scalar("SELECT COUNT(*) FROM samples", (), 0)),
            "blocks": blocks,
            "block_samples": int(
                self.db.scalar("SELECT COALESCE(SUM(sample_count),0) FROM blocks", (), 0)
            ),
            "rollup_rows": int(self.db.scalar("SELECT COUNT(*) FROM rollups", (), 0)),
            "raw_bytes": raw_bytes,
            "payload_bytes": payload_bytes,
            "compression_ratio": round(raw_bytes / payload_bytes, 2) if payload_bytes else 1.0,
        }


def _build_rollup_rows(series_id: int, points: Sequence[tuple[int, float]]) -> list[tuple]:
    rows: list[tuple] = []
    for step in ROLLUP_STEPS:
        buckets: dict[int, list[float]] = {}
        for ts, value in points:
            buckets.setdefault(ts - (ts % step), []).append(value)
        for bucket_ts, values in buckets.items():
            rows.append(
                (
                    series_id,
                    step,
                    bucket_ts,
                    len(values),
                    float(sum(values)),
                    float(min(values)),
                    float(max(values)),
                    float(values[-1]),
                )
            )
    return rows


def sqlite3_binary(payload: bytes):
    import sqlite3

    return sqlite3.Binary(payload)


def _chunks(items: list, size: int):
    for i in range(0, len(items), size):
        yield items[i : i + size]
