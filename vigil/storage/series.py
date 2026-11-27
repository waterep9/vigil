"""序列与倒排索引仓库。

写入路径只在中招新序列时写 postings；查询路径先取 posting 交集，再对候选集做
剩余匹配器的精确校验。这样常见形态 ``metric{service="api",region="cn"}`` 的候选集
只与目标子集同阶，不会退化成全表扫描。
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Iterable, Sequence

from ..domain import labels as L
from ..domain.matchers import Matcher
from .db import Database


@dataclass
class SeriesRow:
    id: int
    labels: L.Labels
    metric: str
    created_at: int
    last_seen_at: int


class SeriesStore:
    def __init__(self, db: Database):
        self.db = db

    # ------------------------------------------------------------------ write
    def ensure_many(
        self, items: Sequence[L.Labels], now: int, *, limit: int | None = None
    ) -> dict[str, tuple[int, bool]]:
        """批量登记序列：先一次查询已有键，再在一个事务里补齐缺失的。

        单条序列一次事务是典型的写放大：50 个新序列 = 50 次 COMMIT，实测把
        一个 200 样本的批次从 3ms 拖到 130ms。批量登记后整批只提交一次。
        ``limit`` 用于基数上限：超出的新序列不会返回，由调用方逐条拒绝。
        """
        keys: list[str] = []
        by_key: dict[str, L.Labels] = {}
        for labels in items:
            key = L.label_key(labels)
            if key not in by_key:
                by_key[key] = labels
                keys.append(key)

        resolved: dict[str, tuple[int, bool]] = {}
        for chunk in _chunks(keys, 400):
            marks = ",".join("?" * len(chunk))
            for row in self.db.query_all(
                f"SELECT id, label_key FROM series WHERE label_key IN ({marks})", chunk
            ):
                resolved[str(row["label_key"])] = (int(row["id"]), False)

        missing = [key for key in keys if key not in resolved]
        if limit is not None:
            remaining = max(0, limit - len(resolved) - self.count())
            missing = missing[:remaining]
        if not missing:
            self._touch(resolved, now)
            return resolved

        with self.db.tx() as conn:
            for key in missing:
                labels = by_key[key]
                # 持有写锁后先查再插，跨进程也不会撞 UNIQUE
                row = conn.execute(
                    "SELECT id FROM series WHERE label_key = ?", (key,)
                ).fetchone()
                if row is not None:
                    resolved[key] = (int(row[0]), False)
                    continue
                cur = conn.execute(
                    "INSERT INTO series(metric, labels, label_key, fingerprint, "
                    "created_at, last_seen_at) VALUES(?,?,?,?,?,?)",
                    (
                        L.metric_name(labels),
                        json.dumps(L.label_values(labels), ensure_ascii=False, separators=(",", ":")),
                        key,
                        L.fingerprint(labels),
                        now,
                        now,
                    ),
                )
                series_id = int(cur.lastrowid)
                conn.executemany(
                    "INSERT OR IGNORE INTO postings(name, value, series_id) VALUES(?,?,?)",
                    [(name, value, series_id) for name, value in labels],
                )
                resolved[key] = (series_id, True)

        self._touch(resolved, now)
        return resolved

    def _touch(self, resolved: dict[str, tuple[int, bool]], now: int) -> None:
        """更新 last_seen_at，但只在"确实过期"时才写。

        每个批次都 UPDATE 全部序列等于把写放大再翻一倍；这里先做一次只读判断，
        过期阈值取 60s，活跃序列几乎不会触发写事务。
        """
        ids = [sid for sid, created in resolved.values() if not created]
        if not ids:
            return
        cutoff = now - 60_000
        stale: list[int] = []
        for chunk in _chunks(ids, 400):
            marks = ",".join("?" * len(chunk))
            stale.extend(
                int(row["id"])
                for row in self.db.query_all(
                    f"SELECT id FROM series WHERE id IN ({marks}) AND last_seen_at < ?",
                    (*chunk, cutoff),
                )
            )
        if not stale:
            return
        with self.db.tx() as conn:
            conn.executemany(
                "UPDATE series SET last_seen_at = ? WHERE id = ?", [(now, sid) for sid in stale]
            )

    # ------------------------------------------------------------------- read
    def get(self, series_id: int) -> SeriesRow | None:
        row = self.db.query_one("SELECT * FROM series WHERE id = ?", (series_id,))
        return self._to_row(row) if row else None

    def get_many(self, ids: Sequence[int]) -> dict[int, SeriesRow]:
        if not ids:
            return {}
        out: dict[int, SeriesRow] = {}
        for chunk in _chunks(list(ids), 400):
            marks = ",".join("?" * len(chunk))
            for row in self.db.query_all(f"SELECT * FROM series WHERE id IN ({marks})", chunk):
                item = self._to_row(row)
                out[item.id] = item
        return out

    def count(self) -> int:
        return int(self.db.scalar("SELECT COUNT(*) FROM series", (), 0))

    def metric_names(self) -> list[str]:
        return [
            str(r["metric"])
            for r in self.db.query_all("SELECT DISTINCT metric FROM series ORDER BY metric")
        ]

    def label_names(self) -> list[str]:
        return [
            str(r["name"])
            for r in self.db.query_all(
                "SELECT DISTINCT name FROM postings WHERE name != '__name__' ORDER BY name"
            )
        ]

    def label_values(self, name: str) -> list[str]:
        return [
            str(r["value"])
            for r in self.db.query_all(
                "SELECT DISTINCT value FROM postings WHERE name = ? ORDER BY value", (name,)
            )
        ]

    def match(self, metric: str | None, matchers: Iterable[Matcher]) -> list[int]:
        matchers = list(matchers)
        posting_sets: list[set[int]] = []

        if metric:
            posting_sets.append(self._postings("__name__", metric))

        residual: list[Matcher] = []
        for matcher in matchers:
            if matcher.name == "__name__" and matcher.op == "=":
                posting_sets.append(self._postings("__name__", matcher.value))
            elif matcher.op == "=" and matcher.name != "__name__":
                posting_sets.append(self._postings(matcher.name, matcher.value))
            else:
                residual.append(matcher)

        if not posting_sets:
            # 只有负向匹配器：退化为该指标的序列集合（有上限保护），仍然只扫一次索引
            if metric:
                candidates = self._postings("__name__", metric)
            else:
                candidates = {
                    int(r["id"])
                    for r in self.db.query_all("SELECT id FROM series LIMIT 200000")
                }
            ids = sorted(candidates)
        else:
            posting_sets.sort(key=len)
            ids = sorted(_intersect(posting_sets))

        if not ids:
            return []

        if not residual:
            return ids

        rows = self.get_many(ids)
        return [sid for sid in ids if sid in rows and all(m.match(rows[sid].labels) for m in residual)]

    # ------------------------------------------------------------------ helper
    def _postings(self, name: str, value: str) -> set[int]:
        rows = self.db.query_all(
            "SELECT series_id FROM postings WHERE name = ? AND value = ?", (name, value)
        )
        return {int(r["series_id"]) for r in rows}

    @staticmethod
    def _to_row(row) -> SeriesRow:
        labels = L.labels_from_storage(row["label_key"])
        return SeriesRow(
            id=int(row["id"]),
            labels=labels,
            metric=str(row["metric"]),
            created_at=int(row["created_at"]),
            last_seen_at=int(row["last_seen_at"]),
        )


def _intersect(sets: list[set[int]]) -> set[int]:
    result = set(sets[0])
    for other in sets[1:]:
        if not result:
            return set()
        result &= other
    return result


def _chunks(items: list, size: int) -> Iterable[list]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def now_ms() -> int:
    return int(time.time() * 1000)
