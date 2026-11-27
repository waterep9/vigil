# Vigil · 轻量可观测性后端（指标采集 + 告警）

一个可以真跑起来的指标与告警平台：采集端把指标写进来，它负责落盘、压缩、按 PromQL 子集查询、
按规则持续评估、把告警推给通知通道。整套系统只有一个 Python 依赖面（FastAPI + SQLite），
但内部是按"时序数据库 + 规则引擎 + 通知管道"的边界拆开的，而不是一个 CRUD 服务。

> 目标读者：想看清"指标从写入到告警"整条链路怎么设计的人。
> 所有性能数字、故障结论都是在本机实测得到的，包含失败的那部分（见「设计取舍」与「已知限制」）。

---

## 1. 它解决什么问题

监控系统最容易做错的三件事，这个项目逐个给答案：

| 问题 | 常见做法（及其代价） | Vigil 的做法 |
| --- | --- | --- |
| 写入放大 | 每条样本一次 INSERT，序列多了直接打满磁盘 | head 行式可写 + 批量序列登记 + 单事务提交，批次内只提交一次 |
| 查询随数据量线性变慢 | 每次都全表扫原始样本 | 冷数据封存成压缩 block（一行多值），长区间走下采样 rollup |
| 告警噪音与漏报 | 条件一命中就发通知，恢复再发一次 | 状态机 `pending → firing → resolved`，`for` 持续时间抑制抖动，静默窗口抑制通知但不隐藏状态 |
| 通知丢失 | 评估线程里直接发 HTTP，下游超时就把评估拖垮 | 事务性 Outbox + 指数退避 + 死信 + 幂等键，投递与评估解耦 |

---

## 2. 能力一览

**存储与查询**
- 标签数据模型（`metric{label="v"}`），`= / != / =~ / !~` 匹配，正则全匹配
- 倒排索引（postings）选序列，负向匹配也不退化为全表扫描
- head（可变行式）+ block（不可变压缩块）+ rollup（300s / 3600s 下采样）三层存储
- PromQL 子集：`sum/avg/min/max/count/stddev`、`by/without`、`rate/increase`、`*_over_time`、
  `topk/bottomk`、标量运算与阈值过滤
- 查询保护：序列数上限、点数上限、步长校验，异常输入返回 422 而不是拖垮进程

**写入**
- 逐条校验（指标名/标签/value/时间戳），拒绝而不是静默丢弃，响应里带原始索引
- `batch_id` 幂等：重放返回 `duplicate=true`，不重复计数
- 令牌桶限流（按 actor），429 + `Retry-After`
- 序列基数上限保护，超出后只允许写已有序列

**告警**
- 规则 = 表达式 + `for` 持续时间 + 严重级别 + 分组，版本号随修改自增
- 状态机落库：`active_at` 持久化，进程重启不丢计时
- 事件表记录每次迁移（含认领 ack），控制台可看时间线
- 静默窗口按标签匹配，只抑制通知，不改变告警状态
- 试算 / 干跑接口：上线前先看"这条规则现在会命中几条"

**通知**
- 通道：`webhook`（HTTP POST）与 `demo`（落本地表，用于端到端验证）
- Outbox 队列：`dedup_key` 唯一约束保证幂等，条件 UPDATE 抢占防止重复投递
- 指数退避（1s, 2s, 4s… 上限可配），超过 `max_attempts` 落死信，支持人工重放

**运维**
- 四种角色令牌（admin / operator / viewer / agent），写操作全部落审计日志
- `/api/v1/self/metrics` 输出 Prometheus 文本格式——这个服务自己也能被自己监控
- 健康检查、就绪检查、一键灌演示数据、手动封存、立即评估

---

## 3. 架构

```mermaid
flowchart TB
    subgraph 接入
        A[采集端 / Agent] -->|POST /api/v1/ingest| B[FastAPI 路由]
        B --> C[令牌鉴权 · 令牌桶限流 · batch 幂等]
    end

    subgraph 写入路径
        C --> D[逐条校验<br/>拒绝并回传索引]
        D --> E[批量序列登记<br/>series + postings 倒排索引]
        E --> F[(head: samples<br/>可变行式, 单事务)]
    end

    subgraph 存储引擎
        F -->|窗口关闭后封存| G[(blocks<br/>delta + zlib 压缩块)]
        G --> H[(rollups<br/>300s / 3600s 聚合)]
        F -.->|超过保留期| I[purge]
        G -.->|超过保留期| I
    end

    subgraph 查询路径
        Q[GET /query_range] --> R[PromQL 子集解析]
        R --> S[postings 选序列]
        S --> T[head + block 合并读<br/>按时间栅格求值]
        T --> U[聚合 / 过滤 / TopK]
    end

    subgraph 告警与通知
        V[后台线程 10s] --> W[规则评估<br/>instant vector]
        W --> X{状态机<br/>pending → firing → resolved}
        X --> Y[(notifications<br/>Outbox)]
        Y --> Z[Dispatcher 1s 轮询<br/>退避 · 死信 · 幂等]
        Z --> AA[webhook / demo]
    end

    U --> V
```

### 分层与模块

```
vigil/
├── domain/          纯领域逻辑，不依赖框架与存储
│   ├── labels.py    标签规范化、指纹、可读描述
│   ├── matchers.py  = / != / =~ / !~ 语义（缺失标签按空串）
│   └── query.py     词法 + 递归下降语法分析 → AST
├── storage/         持久化，只有 SQLite 一种实现
│   ├── db.py        连接管理（线程复用/WAL/事务）、全部 DDL
│   ├── series.py    序列登记与倒排索引检索
│   ├── samples.py   head + block 编解码 + rollup + 封存/清理
│   ├── rules.py     规则版本化 CRUD
│   ├── alerts.py    告警实例、状态迁移、事件时间线
│   ├── notify.py    通道与 Outbox 队列
│   ├── silences.py  静默窗口
│   └── audit.py     审计日志 + 后台任务租约
├── engine/          业务流程
│   ├── ingest.py    校验 → 限流 → 幂等 → 登记 → 落盘
│   ├── evaluator.py 查询执行器（矩阵取数 + 逐 step 求值）
│   ├── rules.py     规则评估与告警状态机
│   ├── dispatcher.py 通知投递、退避、死信
│   ├── compactor.py  封存与清理（带租约互斥）
│   └── stats.py      进程内计数器、可控时钟
├── api/             FastAPI：路由 / 鉴权 / 请求模型
├── runtime.py       装配所有组件 + 单条后台调度线程
└── web/             零依赖单页控制台（原生 JS + SVG 图表）
```

依赖方向是单向的：`api → engine → storage → domain`。`domain` 里没有任何 `import fastapi/sqlite3`，
所以表达式语义、标签规则可以脱离服务和数据库单独测试（`tests/test_domain.py` 22 个用例全部只测纯逻辑）。

### 数据模型

| 表 | 作用 | 关键约束 |
| --- | --- | --- |
| `series` | 序列登记（metric + 标签） | `label_key` 唯一 |
| `postings` | 倒排索引 `(name, value) → series_id` | 主键三列，`WITHOUT ROWID` |
| `samples` | head 原始样本 | 主键 `(series_id, ts)`，同 ts 覆盖 |
| `blocks` | 封存后的压缩块 | 主键 `(series_id, block_start)`，不可变 |
| `rollups` | 下采样聚合 | 主键 `(series_id, step, bucket_ts)` |
| `rules` | 告警规则 | `name` 唯一，`version` 自增 |
| `alerts` | 告警实例 | `(rule_id, fingerprint)` 唯一 |
| `alert_events` | 状态迁移审计 | 追加写 |
| `notifications` | 通知 Outbox | `dedup_key` 唯一 |
| `silences` | 静默窗口 | 标签匹配器 JSON |
| `ingest_batches` | 写入批次幂等 | `batch_id` 主键 |
| `audit_log` | 操作审计 | 只记写操作 |
| `leases` | 后台任务互斥 | 过期时间 |

---

## 4. 关键设计取舍

这一节只写"为什么这么选"，以及**选错的代价**。数字都是实测。

### 4.1 head 用行式，冷数据用压缩 block

一行一样本写入简单、支持同 ts 覆盖（重采、补点），但查询要按行扫；block 一行存一个窗口的整段序列，
查询按 block 读。代价是封存逻辑复杂（要保证不丢不重）。收益是查询的 CPU/IO 从"样本数"降到"block 数"。

压实测（1 小时 / 5 分钟采样，288 点）：`delta 时间戳 + float64 + zlib(9)` 为 **5.97 字节/点（2.7x）**。
还试过 Gorilla 风格的"值 XOR + zlib"，结果 **7.23 字节/点（2.2x）**——异或把"相邻浮点高位相同"的规律
打散成低位噪声，反而破坏了 zlib 依赖的字节级重复。所以最终**没有**采用 Gorilla 编码，把这段测量写进
`samples.py` 的注释里，避免后人再走一遍。

> 小 block 压缩率会明显变差：演示环境 block 窗口 5 分钟、每分钟 1 点 = 5 点/块，压缩比只有 1.3x
> （zlib 头开销占比太高）。**生产建议 `VIGIL_BLOCK_WINDOW_MS=7200000`（2h）**。

### 4.2 写入必须按批次提交，不能按序列提交

最初每个新序列单独开事务：一个 200 样本、50 序列的批次 = 50 次 COMMIT。实测 p50 从 9ms 涨到 **126ms**，
吞吐只有 **8.7 rps**。改成"整批一次登记 + 样本与批次计数同事务"后：p50 **7~9ms**，吞吐 **110~130 rps**
（单进程 SQLite）。

### 4.3 封存必须按 block 提交，不能一个大事务

第一版把一批 block 的封存 + rollup 全塞进一个事务，写入方被 `busy_timeout` 拖住，**p99 到了 11 秒**。
改成每个 block 一个短事务后 p99 回落到 **0.7~1.7s**（剩余尖刺来自 SQLite 单写者饱和，见下）。

顺带关掉了 `wal_autocheckpoint`：它在 COMMIT 里执行并等待所有读者退出，高写入下表现为周期性尖刺；
改由 compactor 每 10s 做一次 `wal_checkpoint(PASSIVE)`。

### 4.4 进程内读并发要串行化（反直觉，但实测如此）

Python 的 `sqlite3` 在 `sqlite3_step` 前后释放/重取 GIL。多线程同时扫大结果集时会退化成"车队"：

| 场景（3.9 万行，8 线程并发读） | 吞吐 | 单次 p50 |
| --- | --- | --- |
| 不加闸门 | 1.8 rps | 4380 ms |
| 进程内串行（`Semaphore(1)`） | **26.1 rps** | **39 ms** |

所以 `SampleStore` 里有一个 `read_gate`（默认 1，可用 `VIGIL_READ_CONCURRENCY` 调整）。
真正的并行靠**多进程**：`uvicorn --workers 4` 时查询吞吐从 8.5 rps 提升到 96 rps（旧版本实测，
修复写入放大后未重测多进程数字，量级结论不变）。

### 4.5 `presence = 命中`

规则表达式自带阈值（`sum(rate(...)) > 0.05`），**结果里存在该序列就等于告警条件成立**。
这样不需要为每个序列再解释一次阈值语义，"序列消失"天然等价于"恢复"。代价是不支持
"返回具体数值再做阈值判断"的两段式规则（例如 `predict_linear` 这类）。

### 4.6 `for` 以 `active_at` 为基准，落库

`active_at` 存在 alerts 表里，进程重启不会重置计时；代价是两轮评估之间条件短暂消失又出现时，
会因为实例已被 resolved 而重新计时。宁可多一次 pending，也不要少一次 firing。

### 4.7 通知走 Outbox 而不是在评估里直发

评估是 10s 一轮的周期任务，把 HTTP 调用塞进去，一次 5s 超时就整体漂移。改成先把"要发的通知"落库，
独立 dispatcher 按租约取任务。代价是通知延迟增加一个轮询周期（默认 1s），换来的是重试、死信、重放、幂等。

### 4.8 静默抑制通知但不隐藏状态

运维最怕"静默之后没人知道其实一直在坏"。所以静默只把通知标成 `suppressed`，告警仍然照常
`pending → firing`，控制台上照常能看到。

---

## 5. 快速开始

### 本地运行（Python 3.10+）

```bash
python -m venv .venv
.venv/bin/pip install -r requirements-dev.txt      # Windows: .venv\Scripts\pip
.venv/bin/python -m vigil                          # 默认 http://127.0.0.1:8080
```

打开浏览器访问 `http://127.0.0.1:8080`，控制台默认使用 `dev-admin-token`。
点「灌入演示数据」即可看到完整链路：1 小时合成指标 → 两条规则 → 2 条 firing 告警 → 2 条通知投递。

### Docker

```bash
docker compose up --build -d
curl -s http://127.0.0.1:8080/api/v1/healthz
curl -s -X POST -H "X-API-Token: dev-admin-token" http://127.0.0.1:8080/api/v1/admin/bootstrap
```

> 说明：本机没有 Docker，`docker-compose.yml` 只做了 YAML 解析校验和镜像构建路径的等价性验证
> （`pip install --target` 验证包安装 + 静态资源打包），**容器未实际启动过**，这一点不粉饰。

### 默认令牌（务必替换）

| 环境变量 | 角色 | 能力 |
| --- | --- | --- |
| `VIGIL_TOKEN_ADMIN` | admin | 全部，含封存/演示数据 |
| `VIGIL_TOKEN_OPERATOR` | operator | 读 + 改规则/静默/通道/认领告警 |
| `VIGIL_TOKEN_VIEWER` | viewer | 只读 |
| `VIGIL_TOKEN_AGENT` | agent | 只能写入样本（不能查询） |

### 控制台

| 概览 | 查询 |
| --- | --- |
| ![概览](screenshots/overview.png) | ![查询](screenshots/explore.png) |

| 规则 | 告警 |
| --- | --- |
| ![规则](screenshots/rules.png) | ![告警](screenshots/alerts.png) |

---

## 6. API

完整交互式文档在运行后的 `/docs`（OpenAPI）。核心接口：

### 写入

```bash
curl -X POST http://127.0.0.1:8080/api/v1/ingest \
  -H "X-API-Token: dev-agent-token" -H "Content-Type: application/json" \
  -d '{
    "batch_id": "agent-01-20261127-2030",
    "samples": [
      {"metric":"http_requests_total","labels":{"service":"checkout","env":"prod"},"value":1024,"ts":1795783800000}
    ]
  }'
# => {"batch_id":"...","accepted":1,"rejected":[],"rejected_count":0,"series_created":1,"duplicate":false}
```

同一 `batch_id` 重放返回 `"duplicate":true` 且不重复计数。

### 查询

```bash
# 即时查询
curl -G http://127.0.0.1:8080/api/v1/query \
  -H "X-API-Token: dev-viewer-token" \
  --data-urlencode 'query=sum by (service) (rate(http_requests_total[5m]))'

# 区间查询
curl -G http://127.0.0.1:8080/api/v1/query_range \
  -H "X-API-Token: dev-viewer-token" \
  --data-urlencode 'query=max(queue_depth) by (service) > 100' \
  --data-urlencode "start=$(( $(date +%s) * 1000 - 3600000 ))" \
  --data-urlencode "end=$(( $(date +%s) * 1000 ))" \
  --data-urlencode 'step=60s'
```

### 规则与告警

```bash
# 创建规则（表达式会在写入前校验）
curl -X POST http://127.0.0.1:8080/api/v1/rules \
  -H "X-API-Token: dev-operator-token" -H "Content-Type: application/json" \
  -d '{"name":"checkout-error-rate","expression":"sum(rate(http_errors_total{service=\"checkout\"}[5m])) > 0.05",
       "for_ms":60000,"severity":"critical","group":"payment","summary":"checkout 错误率异常"}'

# 试算（不改变告警状态）
curl -X POST http://127.0.0.1:8080/api/v1/rules/preview \
  -H "X-API-Token: dev-viewer-token" -H "Content-Type: application/json" \
  -d '{"expression":"max(queue_depth) by (service) > 100"}'

# 告警与时间线
curl -H "X-API-Token: dev-viewer-token" "http://127.0.0.1:8080/api/v1/alerts?state=firing"
curl -H "X-API-Token: dev-viewer-token" "http://127.0.0.1:8080/api/v1/alerts/1"
```

### 接口总表

| 方法 | 路径 | 说明 | 权限 |
| --- | --- | --- | --- |
| POST | `/api/v1/ingest` | 批量写入样本 | ingest |
| GET | `/api/v1/query` | 即时查询 | read |
| GET | `/api/v1/query_range` | 区间查询 | read |
| GET | `/api/v1/query_rollup` | 下采样查询（仅已封存区间） | read |
| GET | `/api/v1/series` | 按选择器列序列 | read |
| GET | `/api/v1/labels`、`/label/{name}/values` | 标签清单 | read |
| POST | `/api/v1/query/validate` | 表达式语法校验 | write |
| GET/POST | `/api/v1/rules` | 规则列表 / 创建 | read / write |
| GET/PUT/DELETE | `/api/v1/rules/{id}` | 规则详情 / 更新 / 删除 | read / write |
| POST | `/api/v1/rules/preview`、`/rules/{id}/dryrun` | 试算 | read |
| GET | `/api/v1/alerts`、`/alerts/{id}`、`/alert_events` | 告警与时间线 | read |
| POST | `/api/v1/alerts/{id}/ack` | 认领告警 | write |
| GET/POST | `/api/v1/silences`，DELETE `/silences/{id}` | 静默窗口 | read / write |
| GET/POST | `/api/v1/channels`，PATCH/DELETE `/channels/{id}` | 通知通道 | read / write |
| POST | `/api/v1/channels/{id}/test` | 发测试通知 | write |
| GET | `/api/v1/notifications` | 通知队列与 demo 投递 | read |
| POST | `/api/v1/notifications/{id}/replay` | 重放死信 | write |
| GET | `/api/v1/audit` | 审计日志 | read |
| GET | `/api/v1/overview`、`/self/stats`、`/self/metrics` | 总览与自监控 | read |
| GET | `/api/v1/healthz`、`/readyz` | 健康检查 | - |
| POST | `/api/v1/admin/compact`、`/admin/evaluate`、`/admin/bootstrap` | 运维操作 | admin |

---

## 7. 测试

```bash
.venv/bin/python -m pytest          # 123 passed
```

| 文件 | 覆盖内容 |
| --- | --- |
| `test_domain.py` | 标签规范化/指纹、匹配器语义（含缺失标签与正则全匹配）、语法分析与错误提示 |
| `test_storage.py` | 编解码往返、压缩比、head+block 合并读、封存幂等、rollup 正确性、保留期清理、租约互斥 |
| `test_query_engine.py` | instant/range 语义、lookback、rate 的计数器回绕、聚合/分组、TopK、查询保护 |
| `test_ingest_api.py` | 鉴权矩阵、逐条拒绝、批次幂等、限流 429、基数上限、超大批次 413 |
| `test_rules_api.py` | 规则 CRUD、版本自增、非法表达式 422、重名 409、试算 |
| `test_alert_lifecycle.py` | pending→firing→resolved、for 持续时间、重新武装、静默、去重、坏规则隔离 |
| `test_notifications.py` | 投递成功、指数退避、死信、重放、抢占互斥、租约回收、通道停用 |
| `test_auth_audit.py` | 四角色权限、审计只记写操作、静默参数校验 |
| `test_e2e.py` | 灌数据 → 告警 → 通知 → 查询 → 封存 → 恢复的完整链路，以及 OpenAPI/控制台可用性 |
| `test_smoke.py` | 启动、健康检查、最小写入查询链路 |

所有时间相关逻辑用 `ManualClock` 驱动，不靠 `sleep`，所以 123 个用例跑完约 8 秒。

---

## 8. 压测与故障演练

### 压测（Windows 11 / 24 核 / Python 3.12.10 / 单 uvicorn 进程 / SQLite WAL）

```bash
python scripts/loadtest.py --duration 20 --concurrency 8 --series 30 --batch 30
```

| 阶段 | 结果 |
| --- | --- |
| 写入（8 并发 × 30 样本） | **130 rps**，p50 **7.3ms**，p95 146ms，p99 1.7s，0 失败 |
| 写入（4 并发 × 150 样本） | **110 rps ≈ 16.5k 样本/s**，p50 9.1ms，p95 85ms |
| 查询（8 并发 range，30 序列 × 5 分钟） | **353 rps**，p50 **21.4ms**，p95 29.8ms，p99 39ms |
| 存储 | head 87 行 / 108 block / 122 行 rollup，压缩比 1.3x（5 分钟小 block） |

写入的 p99 尾部来自 SQLite 单写者饱和（130 rps × 9ms ≈ 写锁利用率 1.1）。**样本/秒取决于批量大小，
不取决于请求数**：把 150 个样本塞进一个批次，同样 110 rps 就是 16.5k 样本/秒。

### 故障演练（对着真实运行的服务，全 HTTP）

```bash
python scripts/scenarios.py
# 10/10 项通过
```

| 场景 | 验证点 | 实测结果 |
| --- | --- | --- |
| 写入幂等 | 同 `batch_id` 重放 | `duplicate=true`，计数不变 |
| 逐条校验 | 非法指标名/类型/超前时间戳 | 1 成功 3 拒绝，返回原始索引与原因 |
| 并发同 ts 写入 | 8 线程写同一 (series, ts) | 收敛为 1 条序列，后写覆盖 |
| 超大批次 | 5001 条样本 | 413，提示拆分批次 |
| 告警状态机 | for=3s | pending → firing → resolved，事件序列完整 |
| 下游不可达 | webhook 指向关闭端口 | 重试 2 次后落死信，`last_error` 保留 |
| 静默窗口 | 匹配 service=checkout | 告警仍 firing，通知 `suppressed`，0 投递 |
| 封存与一致性 | 1 小时数据 | 封存 12 block，查询结果逐点一致，rollup 11 桶 |
| 查询保护 | 1s 步长 / 非法表达式 | 均 422，进程不受影响 |
| 缺失指标 | 规则引用不存在的指标 | 不报错、不产生告警，其他规则继续评估 |

---

## 9. 已知限制

诚实地列出来，避免被当成"生产级 TSDB"：

1. **单写者**：SQLite 一次只有一个写事务，单进程写入上限约 130 事务/秒。要更高吞吐需要换成
   追加式 WAL + LSM，或把写入拆到多个分片库。
2. **查询是单机内存计算**：一次查询把窗口内样本全部读进内存再逐 step 求值，受 `max_query_points`
   保护但没有流式执行；超长区间应改走下采样接口。
3. **没有集群**：无副本、无分片、无一致性哈希；`leases` 只解决多进程重复封存。
4. **表达式是子集**：不支持向量间二元运算、子查询、`offset`、`@ modifier`、`absent()`。
5. **通知通道只有 webhook**：没有短信/邮件/企业微信适配器（抽象已经留好：`Sender` 可替换）。
6. **多进程写入**：多个 uvicorn worker 共享一个库文件，写锁竞争会让 p99 变差；生产应把写入
   路由到固定 worker，或改用支持多写者的存储。

### 演进方向（按性价比排序）

1. 把 `notifications` 的 dispatch 拆成独立进程/协程池，避免与查询抢 CPU。
2. 规则评估改成增量：只对"有新数据"的序列做评估，而不是每轮全量。
3. 增加 `absent()` 与向量间比较，覆盖更多真实告警写法。
4. 存储层抽象成接口，加一个 PostgreSQL/ClickHouse 实现，验证领域层与存储实现的解耦。
5. 加 OpenTelemetry trace 导出，让"查询慢在哪一段"可被外部观测。

---

## 10. 目录结构

```
.
├── vigil/                应用代码（见第 3 节分层）
├── tests/                123 个用例，domain 层不依赖服务与数据库
├── scripts/
│   ├── loadtest.py       写入/查询压测，输出分位延迟
│   └── scenarios.py      10 项故障与并发演练（全 HTTP）
├── screenshots/          控制台截图
├── Dockerfile            python:3.12-slim，非 root 运行，带 HEALTHCHECK
├── docker-compose.yml    单服务 + 数据卷
├── .env.example          全部环境变量与默认值
├── Makefile              install / test / run / load / verify / docker
├── ARCHITECTURE.md       更细的架构说明（请求生命周期、并发模型、扩展点）
└── pyproject.toml        打包与 pytest 配置
```

## License

MIT
