# Vigil 架构说明

本文补充 README 里没展开的部分：请求在系统里的完整路径、并发与一致性模型、
存储引擎内部格式，以及每个扩展点该从哪里下手。

---

## 1. 组件与依赖方向

```
+-----------------------------------------------------------+
|  api/        FastAPI 路由、鉴权依赖、请求模型（pydantic）  |
+-----------------------------------------------------------+
             |  只调用 engine 的公开方法
+-----------------------------------------------------------+
|  engine/     写入管线 / 查询执行 / 规则评估 / 通知投递     |
+-----------------------------------------------------------+
             |  只调用 storage 的仓库方法
+-----------------------------------------------------------+
|  storage/    SQLite 访问、编解码、索引、Outbox、租约        |
+-----------------------------------------------------------+
             |  只用 domain 的纯函数与数据结构
+-----------------------------------------------------------+
|  domain/     labels / matchers / query（AST + 解析器）     |
+-----------------------------------------------------------+
```

硬约束：`domain/` 不 import `fastapi`、`sqlite3`、`httpx`；`storage/` 不 import `fastapi`。
可以用一条命令验证：

```bash
grep -rn "import fastapi\|import sqlite3" vigil/domain/ || echo "domain 干净"
```

这样做的好处是表达式语义可以脱离服务单独测（`tests/test_domain.py` 不需要任何 fixture）。

---

## 2. 请求生命周期

### 2.1 写入 `POST /api/v1/ingest`

```
路由 (threadpool)
 ├─ 鉴权：X-API-Token → 角色 agent/operator/admin（需要 ingest scope）
 ├─ 请求体：IngestRequest（只做结构校验，逐条语义校验在 service 里）
 └─ IngestService.ingest
     ├─ 1. 批大小检查（>5000 → 413）
     ├─ 2. batch_id 幂等：先查 ingest_batches；命中直接返回 duplicate
     ├─ 3. 令牌桶限流（按 actor，不足 → 429 + Retry-After）
     ├─ 4. 占位批次：INSERT OR IGNORE，rowcount=0 说明并发重放
     ├─ 5. 逐条解析：指标名/标签/NaN/时间戳（超前 or 超保留期）→ 拒绝并记索引
     ├─ 6. 批量序列登记：一次 SELECT 已有 + 一个事务补齐缺失 + 写 postings
     └─ 7. 样本 upsert + 批次计数回写（同一个事务）
```

第 6、7 步是关键：**一个批次的写事务数固定为 1~2 个**，与序列数无关。
早期版本按序列提交（50 序列 = 50 次 COMMIT），是实测到的最大写入瓶颈。

### 2.2 查询 `GET /api/v1/query_range`

```
路由
 ├─ 鉴权（read scope）
 ├─ 参数解析：start/end 支持毫秒、ISO8601、now-5m；step 支持 60s / 数字
 └─ QueryEngine.query_range
     ├─ 1. 解析表达式 → AST（解析失败 → 422）
     ├─ 2. 计算最大回溯窗口 = max(区间函数 range) + lookback(默认 5m)
     ├─ 3. 对每个选择器：postings 求交 → series_id 列表 → 标签行
     ├─ 4. 一次性取数：head 行 + 相关 block 解码，按 ts 合并（head 优先）
     ├─ 5. 时间栅格逐点求值：instant selector 取 lookback 内最近样本；
     │     区间函数取 (t-range, t] 的窗口
     ├─ 6. 聚合 → 过滤 → TopK
     └─ 7. 结果序列化 + 预算检查（点数/序列数超限 → 422）
```

第 3~4 步每个选择器只查一次库，N 个 step 不会放大成 N 次查询。

### 2.3 规则评估（后台线程，默认 10s）

```
Runtime._loop → tick_evaluate(now)
 └─ 对每条启用的规则
     ├─ 解析表达式（语法错误 → 记 last_error，不影响其它规则）
     ├─ instant_vector(表达式, now) → 命中的序列集合
     ├─ 对每个序列：fingerprint = sha1(标签串)[:16]
     │   ├─ 无实例           → 建 pending，active_at = now；for=0 直接 firing
     │   ├─ pending 且超时   → firing + 入队通知
     │   ├─ firing           → 只更新 value / last_eval_at
     │   └─ resolved 且命中  → 重新武装：复用同一行，重置 active_at
     └─ 本轮没命中但实例还活着 → resolved + 入队通知（仅当曾 firing）
```

### 2.4 通知投递（后台线程，默认 1s）

```
tick_dispatch(now)
 ├─ reclaim_stale：worker 崩溃留下的 sending 超过租约 → 回到 queued
 ├─ due(now)：status=queued 且 next_attempt_at <= now 且通道启用
 ├─ claim(id)：条件 UPDATE，抢占失败就跳过（多 worker 不重复投递）
 ├─ 投递
 │   ├─ 成功 → delivered（attempts+1）
 │   └─ 失败 → attempts+1 >= max_attempts ? dead : queued(next=now+2^n)
 └─ 统计计数
```

---

## 3. 并发与一致性模型

### 3.1 线程模型

一个进程里只有三类线程：

| 线程 | 职责 | 说明 |
| --- | --- | --- |
| 事件循环 | ASGI 收发 | uvicorn 默认 |
| 线程池（anyio，默认 40） | 执行同步路由 | 路由都是 `def`，DB 操作不阻塞事件循环 |
| `vigil-worker` | 评估 + 投递 + 封存 | 单线程轮询三个到期时间，避免写竞争 |

后台只开一条线程是刻意的：三类任务都短，一条线程足够，且避免 SQLite 写锁自相残杀。

### 3.2 数据库连接

- 每线程一个连接（`threading.local`），`check_same_thread=False` 只是保险；
- `WAL` + `synchronous=NORMAL` + `busy_timeout=15s`；
- 写事务显式 `BEGIN IMMEDIATE`，把并发写线性化，避免延迟事务升级失败；
- `wal_autocheckpoint=0`，由 compactor 定期 `PASSIVE checkpoint`；
- 读路径有 `read_gate`（默认 1）——原因见 README 4.4 的 GIL 车队测量。

### 3.3 一致性边界

| 场景 | 保证 | 实现 |
| --- | --- | --- |
| 同批次重放 | 至多一次 | `ingest_batches.batch_id` 主键 + 先占位后写入 |
| 同 (series, ts) 并发写 | 后写覆盖，最终一条 | 主键 upsert |
| 封存不丢不重 | 单 block 原子 | 一个 block 一个事务：INSERT block + DELETE head + UPSERT rollup |
| 多进程封存 | 只有持有租约者执行 | `leases` 条件 UPDATE + 60s 过期 |
| 通知不重复 | 同一状态迁移同通道只有一条 | `notifications.dedup_key` 唯一 |
| 通知不丢 | 至少一次 | 先落库再投递；失败退避重试，超限进死信可重放 |

---

## 4. 存储引擎内部

### 4.1 写入视图 vs 查询视图

```
写入：samples(series_id, ts, value)  ← 主键去重，可覆盖
                │ 窗口关闭（block_start + window <= now - seal_delay）
                ▼
封存：blocks(series_id, block_start, payload)  ← 不可变
                │ 同时物化
                ▼
聚合：rollups(series_id, step, bucket_ts, count, sum, min, max, last)
```

查询时 head 与 block 合并：先读 head，再读覆盖区间且反序列化后落在区间内的 block，
按 ts 排序去重（head 优先，因为它是较新的写入）。

### 4.2 块编码

```
byte 0      : 0x81（magic）
varint      : n（样本数）
varint      : 首个 ts
varint * n-1: 相邻 ts 的 delta
float64 * n : 值（小端）
→ zlib(level=9) 整体压缩
```

解码用 `struct.unpack_from("<Nd")` 一次取出全部值，避免逐点解包。

### 4.3 下采样

每个 block 封存时同时写 300s 与 3600s 两档：

```
bucket_ts = ts - ts % step
count / sum / min / max / last
```

`GET /api/v1/query_rollup` 只读 rollup，返回桶级聚合；缺失桶**跳过而不是补 0**，
避免把"没有数据"误判成"值为 0"。

### 4.4 保留期

`purge` 按批删除（每批 ≤2000 行，避免长事务）：

| 数据 | 默认保留 |
| --- | --- |
| head 样本 | 24h |
| block | 24h（原始精度，之后只留 rollup） |
| rollup | 7d |
| 已恢复告警 / 已投递通知 | 7d |

---

## 5. 失败模式与恢复

| 失败 | 表现 | 系统行为 |
| --- | --- | --- |
| 采集端重复推送 | 同一批次多次到达 | `duplicate=true`，不重复计数 |
| 采集端时钟快 | ts 超前 >5min | 该条拒绝（不污染时间轴） |
| 通知下游挂掉 | webhook 超时/5xx | 指数退避重试，超限进死信，可人工重放 |
| worker 崩溃在投递中 | 通知停在 `sending` | 租约过期后 `reclaim_stale` 重新入队 |
| 规则表达式写错 | 解析失败 | 只影响该规则，`last_error` 暴露在列表页 |
| 查询过重 | 点数/序列数超限 | 422 + 明确提示，不 OOM |
| 磁盘写满 | SQLite 写失败 | 500 并记录日志；读仍可用（WAL） |
| 进程重启 | 计时丢失风险 | `active_at` 落库，`for` 持续时间不重置 |

---

## 6. 扩展点

### 6.1 换存储实现

`engine/` 只依赖 `SeriesStore / SampleStore / RuleStore / AlertStore / NotifyStore / SilenceStore`
的方法签名。要接 PostgreSQL 或 ClickHouse：

1. 新建 `storage/pg_*.py` 实现同名方法；
2. `Runtime.__init__` 里按配置选择实现；
3. `engine/` 与 `api/` 一行不改。

注意：`SampleStore` 的 `read_gate` 是 SQLite/GIL 特有的补偿措施，换实现时应移除。

### 6.2 加通知通道

实现 `Sender` 协议（`(kind, url, payload) -> None`，失败抛异常），在
`NotifyStore.CHANNEL_KINDS` 注册类型名即可。所有重试/死信/幂等逻辑复用现有 Outbox。

### 6.3 扩表达式

1. `domain/query.py`：加节点或在 `RANGE_FUNCS/MATH_FUNCS` 注册函数名；
2. `engine/evaluator.py`：实现求值分支；
3. 在 `tests/test_domain.py` 与 `test_query_engine.py` 各加一个用例。

### 6.4 集群化路径

当前是单机。要走向集群，最小改动顺序：

1. 元数据（规则/告警/静默/通道）先搬到支持多写的数据库；
2. 样本按 `fingerprint` 分片，写入路由到分片；
3. 查询层做 scatter-gather 与结果归并；
4. 评估器按规则哈希分片，`leases` 换成基于选主的分区所有权。

---

## 7. 被推翻的设计（保留记录）

| 设计 | 为什么做 | 为什么放弃 / 修正 |
| --- | --- | --- |
| 每序列一个写事务 | 实现简单 | 50 序列批次 126ms，p50 恶化 14 倍，改批量登记 |
| 整批 block 一个事务 | 保证原子性 | 持锁过久导致写入 p99 到 11s，改每 block 一事务 |
| Gorilla 值 XOR 编码 | 期望更高压缩 | 实测 2.2x < delta+float64 的 2.7x，破坏 zlib 的字节重复 |
| 进程内多线程并发读 | 以为能提高吞吐 | 8 线程 1.8 rps，串行 26 rps，反直觉但可复现 |
| 自动 checkpoint | 省事 | 发生在 COMMIT 内、等待读者，制造周期性 p99 尖刺，改后台 PASSIVE |
| 在评估线程里直发 HTTP | 少一个组件 | 下游超时拖垮评估节奏，改 Outbox + 独立 dispatcher |
