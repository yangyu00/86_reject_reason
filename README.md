# 86_reject_reason

> 中国移动客服外呼场景下「客户拒绝原因」每日自动分析与优化建议服务。

一句话链路：**SFTP 当天唯一 F0917 文件 → 逐条大模型识别 → WA0233 并立即回传 → 按业务统计占比 + LLM 优化建议 → 每业务一份 WA0235 → 入库 + 回传**。

读侧闭环：两个查询接口 `rejectReasonEchoAll` / `rejectReasonEchoOne` 由本项目提供（见第 11 节），与写侧共用同一份 `output/results.db`。

---

## 1. 当前实现要点

| 项目 | 当前实现 |
| --- | --- |
| 每日触发 | **`RR_UPDATE_HOUR`:00 硬触发**：到点时上一轮未结束则无条件终止（cancel + 中止信号），立即以当天日期开启新一轮；上一轮已完成则安静等待到点 |
| 10 万条跑不完 | **缓冲时间倒推的阶段一截止**：「下一个触发点 − 缓冲」到点即停止单条处理，用已处理部分生成 WA0233 → 立即回传 → **无条件进入阶段二**；调度层的每日触发抢占优先于该截止 |
| 输入长度 | **动态装桶取 `min(context_window, max_input_tokens)`**：模型标称 32K、服务端单次输入只收 16K 时按 16K 封顶，极端长文本自动裁剪，不再发出超限请求 |
| 单条处理成本 | **一次调用**直接出 `label_idx` + 分析过程，标签对齐为本地纯函数 |
| 10 万条内存 | SQLite checkpoint 边处理边落盘（WAL + `mark_batch` 一次事务），`ORDER BY row_no` 流式物化，内存恒定 |
| 输入解析 | 阶段一**完整解析输入一遍**：同时计数、缓存待处理行、产出工作项；失败补跑从 checkpoint 缓存取原始记录，不回读输入 |
| 阶段二明细 | WA0233 只读一遍：统计占比 + 按业务溢出到临时 spool；之后流式分块消费，内存只随在途任务数，不再全量驻留 |
| 阶段二并发 | 所有业务共用一个有界任务池，单条完成即补位，消除「凑满一批才发、等最慢那条」的队头阻塞 |
| 目录命名 | `inbox/`；`output/` |
| 阶段二统计 | 标准库 `csv` + `Counter` 流式统计 |
| 多业务文件名 | 一次分配互不冲突的秒戳，零覆盖 |
| 回传 | 拆成两次：WA0233 阶段一结束即传；WA0235 阶段二结束再传，失败还会补传 |
| 远端取数 | 按「当天日期 + 命名契约」发现**当天唯一**待处理文件，精确名优先 |
| 并发 | `max_concurrency` 全局信号量 + TPM 滑动窗口限流（额度不足时锁外等待，结算可提前唤醒） |
| 每日必有产物 | 阶段一异常 / 0 行 / LLM 全挂 / 阶段二异常，都补 0 行 WA0233 + 占位 WA0235 再回传；抢占时仍不落盘 |
| 磁盘有界 | 保留期清理覆盖中断残留 `.part` / `.tmp` / `-wal` / `-shm`；容器日志轮转、归档日志裁剪、输入缓存即时释放 |
| 凭据 | `.gitignore` 与 `.dockerignore` 均已忽略 `.env` |

阶段一状态由单一 `output/.state/stage1_YYYYMMDD.db` 持久化：已完成行同日重跑跳过模型调用不重复计费；失败行带 `attempts` 做有限补跑，剩余行留档供续跑，且**绝不阻塞当日交付**。同库另存本轮待处理行的原始 6 列（`stage1_input`），补跑直接取回，不必重新解析 F0917。

---

## 2. 目录结构

```
.
├── pyproject.toml / requirements.txt     # aiohttp / paramiko（sqlite3 为标准库）
├── .env.example                          # 全部可覆盖项占位模板
├── .gitignore                            # 忽略 .idea/、inbox/、output/ 等
├── README.md
├── Dockerfile                        # 运行时镜像构建（python:3.12-slim）
├── run.sh                            # 容器一键启动脚本
├── how_to_run.txt                    # 容器运行说明
├── requirements-web.txt              # 查询 API 可选依赖清单
├── .dockerignore                     # 构建上下文排除规则
├── io_samples/                           # 输入 / 输出对照样例
│   ├── F0917420261201000000.csv          # 上游：\t 分隔 6 列无表头 TSV
│   ├── WA023320261201000000.csv          # 明细：\t 分隔 8 列无表头
│   └── WA023520261122042929.txt          # 汇总：占比分布 + 分隔线 + 优化建议
├── inbox/                                # SFTP 拉回的当天输入（运行期生成）
├── output/                               # 唯一输出目录
│   ├── WA0233{YYYYMMDD000000}.csv
│   ├── WA0235{YYYYMMDDHHMMSS}.txt       # 每个业务类型一份
│   ├── results.db                       # 本地 SQLite 汇总库（daily_rejection_summary 表，运行期生成）
│   └── .state/stage1_{YYYYMMDD}.db      # 阶段一 checkpoint
├── reject_reason/
│   ├── __main__.py / scheduler.py        # CLI 与每日调度
│   ├── supervisor.py                     # --all：server + 调度双进程看护
│   ├── settings.py / models.py           # 配置与数据契约
│   ├── prompts/                          # Prompt 值对象、28 类标签、本地对齐
│   ├── infra/                            # 模型 / SFTP / 本地 SQLite / TPM 限流 / 保留期
│   ├── api/                              # 读侧查询层：两个 Echo 接口 + 解析 + NDJSON 流
│   │   ├── app.py                        # FastAPI 路由（可选依赖）
│   │   ├── query_service.py              # 查本地 SQLite（asyncio.to_thread）
│   │   ├── parsing.py                    # 占比分布正文反向解析 / 日期归一化
│   │   ├── streaming.py                  # NDJSON 流式协议
│   │   └── date_extract.py               # 复用 ModelClient 抽查询日期
│   ├── web.py                            # --serve 入口（可选依赖）
│   ├── services/
│   │   ├── checkpoint.py                 # SQLite 状态
│   │   ├── analyzer.py                   # 阶段一（单次调用 + 缓冲倒推的绝对截止）
│   │   ├── summarizer.py                 # 阶段二（占比统计 + 建议归纳）
│   │   ├── pipeline.py                   # 两次回传编排
│   │   └── token_budget.py               # token 预算装桶
│   └── utils/text.py                     # JSON 容错 / 脱敏 / 分块
└── tests/                                # 全离线单元测试
```

依赖方向严格自上而下，外部 IO 全部集中在 `infra/`，测试可注入假客户端离线跑通全链路。

---

## 3. 必须实现的三项功能

1. **SFTP 取数**：远端每天只生成一个待处理文件。`SftpGateway.fetch_daily()` 列出远端输入目录，按 `F09174{当天8位日期}{6位时间}.csv` 发现（精确文件名优先），落 `.part` 后原子替换到 `inbox/F09174{date_str}.csv`，并二次校验非空。未就绪时由 `DailyScheduler` 每 10 分钟重试。同一天匹配到多个候选时，`select_daily_input()` 按文件名排序取最后一个并打 WARNING；一个都没匹配到返回 `None`。
2. **逐条分析 → WA0233 → 回传**：`DialogueAnalyzer` 对每条对话调一次大模型，产出「分析过程」和标准「拒绝原因」，写出 `output/WA0233{YYYYMMDD000000}.csv`，`Pipeline` 立刻调 `upload_detail()` 回传远端。
3. **占比 + 建议 → WA0235 → 入库 + 回传**：`BusinessSummarizer` 按业务类型统计拒绝原因占比，用 LLM 分段生成再分层归纳出优化建议，每个业务一份 `WA0235{YYYYMMDDHHMMSS}.txt`，批量写入本地 SQLite 库的 `daily_rejection_summary` 表，最后 `upload_summaries()` 回传。

---

## 4. 核心机制：缓冲时间倒推的阶段一截止

> 本节时间线按部署值 `RR_UPDATE_HOUR=18` 举例；**代码默认值是 19**，由 `.env` / 环境变量覆盖，两者不冲突。

> **两级时间线**（优先级从高到低）：
> 1. **每日 `RR_UPDATE_HOUR`:00 硬触发**：到点无条件 `cancel` 上一轮并置 `AbortSignal`，
>    各阶段边界（模型批次、WA0233 物化、WA0235 写盘、入库、SFTP 取数与回传）
>    检查后立即停止，不再产出或回传，随即开启当天任务；
> 2. **阶段一截止 = 下一个触发点 − `RR_STAGE1_BUFFER_HOURS`**：到点停止消费新行，
>    按已处理部分交付，剩余时间全部留给阶段二（汇总 / 建议 / 入库 / 回传）。
>
> 缓冲 4 小时 + 18:00 触发 ⇒ **14:00 结束阶段一单条处理**，14:00~18:00 是给阶段二的余量。

```
18:00 触发，next_trigger → 次日 18:00
   │
   ├─ 阶段一绝对截止 = 次日 18:00 − 缓冲(4h) = 次日 14:00
   │      ↓ 换算成「从现在起还剩多少秒」→ StageDeadline(remaining)
   │
   ├─ 逐批从输入流取行（惰性，不预读全量）
   ├─ 每条：wait_for(单次模型调用, timeout=min(剩余时间, RR_MODEL_TIMEOUT_SECONDS+5))
   ├─ 每批结果 → checkpoint.mark_batch(done, failed)  ← 一次事务边跑边落盘
   └─ 每批前后检查 deadline.expired()
          │
          ├─ 未到期 → 继续下一批；结束后做有限轮失败补跑（同样受截止约束）
          │
          └─ 到期（14:00）→ 立即停止消费新行
                   ↓
              checkpoint.materialize() 按 row_no 流式写 WA0233（只含已处理行）
                   ↓
              Pipeline 立即回传 WA0233
                   ↓
              无条件进入阶段二：按已处理明细统计 / 建议 / 入库 / 回传 WA0235
                   ↓
              当日任务完成（metrics 标 partial=true、deadline_hit=true），等待到下一个 RR_UPDATE_HOUR:00 触发点
```

要点：

- 截止只约束**阶段一单条处理**，阶段二照常执行——这正是「终止后进入下一阶段」；
- 到点后**不再重试、不再等待**，`asyncio.wait_for` 的超时取「剩余时间」与 `RR_MODEL_TIMEOUT_SECONDS + 5` 的较小值，在途单条调用按该超时截断；
- 部分交付时 WA0233 只含已处理行，保持输入相对顺序（行号不连续是预期行为）；
- `Stage1Outcome` 给出 `csv_path / total_rows / processed_rows / unprocessed_rows / partial / deadline_hit / duration_seconds / retry_rounds / business_types`；`PipelineResult.metrics` 给出 `total_rows / processed_rows / unprocessed_rows / partial / deadline_hit / stage1_duration_seconds / stage1_retry_rounds / summary_files / detail_uploaded / summary_uploaded`；调度层只打 WARNING，不反复重试当天；
- 配置：`RR_STAGE1_BUFFER_HOURS=4`（默认 4 小时）。旧键 `RR_STAGE1_DEADLINE_HOURS` 已废弃，若仍配置则按 `24 − 旧值` 自动换算（20 → 4），`Settings.from_env()` 会打一条 INFO 提示；`RR_STAGE1_DEADLINE_SECONDS>0` 时改为「从启动算 N 秒」，用于压测 / 演练 / 离线回归；
- **无调度上下文**（`--once`、查询 API）时退回 `(24 − 缓冲)` 小时的固定上限，默认即 20 小时；
- 若程序在 14:00 之后才启动（重启补跑），阶段一剩余秒数为 0，不消费新行，直接按 checkpoint 已有行交付并进入阶段二。

### 4.1 单次输入硬上限与动态装桶

模型标称 `RR_MODEL_CONTEXT_WINDOW=32768`（输入 + 输出总上下文），但服务端对
**单次请求输入 prompt 只收 `RR_MODEL_MAX_INPUT_TOKENS=16384` tokens**。只按
`context_window` 装桶会发出超限请求，被截断或 4xx 拒绝，且阶段二分段 / 归纳的
上下文越长越容易踩中。

动态计算统一取：

```
effective_window = min(context_window, max_input_tokens)      # 本例 16384
usable = min(
    (effective_window − max_output_tokens − system − 模板) × budget_safety_ratio
        − reserve_output_tokens,
    TPM 窗口有效额度,
    effective_window − system − 模板                            # 绝对硬顶，下限保护不得反超
)
```

| 环节 | 受约束方式 |
| --- | --- |
| 阶段一单条调用 | 两段对话各占一半 `usable`，合计不超输入硬顶 |
| 阶段二分段建议 | `pack_by_budget` 按 `usable` 贪心装桶；单条超长自动 `clip_item` 裁剪；render 变量再做一次 `budget.clip()` 兜底 |
| 分层归纳 | 同一份 `usable` 装桶 + 裁剪，多层收敛过程每一轮都不超限 |
| 运行时兜底 | `ModelClient._check_input_limit()` 粗估 `system + user_content`，超限时打 ERROR 日志（不在尾部裁模板，避免破坏阶段一的 JSON 输出格式说明） |

`TokenBudget` 的 `max(256, budget)` 下限保护额外受 `hard_content_cap` 封顶，
避免「配置写得很小」时兜底值反而把 16384 的约束架空。关闭该约束把
`RR_MODEL_MAX_INPUT_TOKENS` 设为 `0` 即可（退化为只按 `context_window` 计算）。

---

## 5. 数据契约

### 输入 F0917（`inbox/F09174{YYYYMMDD000000}.csv`）

后缀是 `.csv`，内容是 **制表符 `\t` 分隔、无表头、固定 6 列** 的 TSV，不要按逗号解析。

| 列位 | 0 | 1 | 2 | 3 | 4 | 5 |
| --- | --- | --- | --- | --- | --- | --- |
| 含义 | 手机号 | 用户对话 | 客服对话 | 业务类型 | 日期 | 策略id |

空值 `\N`、`NULL`、`null` 归一化为 `""`（`models.NULL_TOKENS`）；列数不是 6 直接报错。列名唯一定义在 `models.INPUT_COLUMNS`。

### 明细 WA0233（`output/WA0233{YYYYMMDD000000}.csv`）

8 列、`\t` 分隔、**无表头**，顺序：`手机号 / 用户对话 / 客服对话 / 分析过程 / 拒绝原因 / 业务类型 / 日期 / 策略id`。手机号、日期、策略 id 原样透传；对话文本做号码脱敏；先写 `.tmp` 再原子替换。当日 0 条已处理行时不生成空文件。

### 汇总 WA0235（`output/WA0235{YYYYMMDDHHMMSS}.txt`）

每个业务类型一份，全文纯文本、**末尾无换行**：

1. 首行以 `日期\t业务类型\t` 开头，紧跟占比最高的拒绝原因行；分布行固定 101 字符宽（`{label:<60} {percent:^40}\n`），按占比降序、同占比按首次出现顺序；
2. 分布块后 **2 个空行 + 80 个 `=` + 1 个空行**；
3. 分层归纳后的优化建议原文。

落盘内容 = `f"{日期}\t{业务类型}\t{body}"`；入库本地 SQLite 的 `daily_rejection_summary.text` 存的是 `body`（不含前缀），`number` 为该业务当日明细条数。业务类型取「当日实际明细 ∩ 白名单」，没有明细的业务不生成汇总。`io_samples/` 三份样例与程序产物同源，`tests/` 会逐段核验格式。

### 常量与表结构全文（L1 复刻用）

以下取值全部来自 `prompts/labels.py`、`settings.py`、`services/checkpoint.py`、`infra/sqlite_repository.py`、`infra/retention.py`、`infra/sftp_client.py`，照此写出即可与 `tests/` 的逐段核验对齐。

**28 类标准拒绝原因标签（`LABELS`，序号即 `label_idx`，从 1 起）**

1. 短秒挂机
2. 表示流量够用
3. 表示价格太贵不划算/不合适
4. 表示号码/流量很少使用
5. 表示还想要用以前业务/当前业务
6. 表示客户存在多个号卡
7. 表示改套餐/取消业务意向
8. 表示再考虑一下或有需要(以后/到期)再说
9. 表示对来电反感不耐烦
10. 表示家里单位有网/疑似有网
11. 表示手机/宽带老人在用
12. 表示听不清
13. 表示当前有事情在忙
14. 表示存在转网/换卡销号倾向
15. 表示去线下营业厅咨询
16. 表示不信任
17. 表示听不懂
18. 表示对宽带/网速不满
19. 表示偏好不限量
20. 表示已经改了套餐/业务
21. 表示非机主再用/单位卡
22. 表示该卡是校园卡或客户为校园客户
23. 表示在外地
24. 表示当前已有副卡
25. 表示只考虑多一些通话时长
26. 表示不需要副卡
27. 表示不需要定向流量/偏好通用流量/副卡流量
28. 表示新换机

`DEFAULT_REASON = LABELS[0]`（短秒挂机）；`LABELS_TEXT` 为 `f"{index + 1}. {label}"` 逐行拼接，作为阶段一提示词的标签清单注入。

`align_label(raw, label_idx)` 的对齐顺序为：合法序号（1~28）→ 文本精确命中 → 子串包含 → `difflib` 模糊匹配（cutoff=0.6）→ `DEFAULT_REASON`；全过程本地纯函数，零模型调用。

**默认业务白名单（`DEFAULT_BUSINESS_TYPES`，9 类）**：`升档融权益` / `流量包` / `中高端风险修复` / `套餐升档` / `模组升档` / `宽带新装` / `修复` / `宽带提速` / `FTTR`。`RR_BUSINESS_TYPES` 留空时取该集合，非空时按逗号切分并 `strip()` 后覆盖。

**空值记号（`NULL_TOKENS`）**：`\N` / `NULL` / `null`。

**阶段一 checkpoint 表 `stage1_rows`**（`output/.state/stage1_YYYYMMDD.db`）

| 列 | 类型 | 约束 |
| --- | --- | --- |
| row_no | INTEGER | PRIMARY KEY |
| status | TEXT | NOT NULL（`done` / `failed`） |
| payload | TEXT | NOT NULL DEFAULT ''（8 列 JSON 数组） |
| attempts | INTEGER | NOT NULL DEFAULT 0 |
| error | TEXT | NOT NULL DEFAULT '' |

物化按 `SELECT row_no, payload FROM stage1_rows WHERE status='done' ORDER BY row_no` 流式输出。

**汇总库表 `daily_rejection_summary`**（默认 `output/results.db`，标准库 sqlite3）

| 列 | 类型 | 约束 |
| --- | --- | --- |
| id | INTEGER | PRIMARY KEY AUTOINCREMENT |
| date | TEXT | NOT NULL（8 位 `YYYYMMDD`） |
| type | TEXT | NOT NULL |
| number | INTEGER | NOT NULL |
| text | TEXT | NOT NULL（存 `body`，不含 `日期\t业务类型\t` 前缀） |

索引 `idx_daily_rejection_summary_date_type ON "daily_rejection_summary" ("date", "type")`；写入列序 `(date, type, number, text)`；连接开启 `PRAGMA journal_mode=WAL` 与 `PRAGMA busy_timeout=30000`。

**文件名正则**

- 输入发现：`^F09174(\d{8})(\d{6})\.csv$`；输入清理：`^F09174(\d{8})\d{6}\.csv$`
- 输出清理：`^(?:WA0233|WA0235)(\d{8})\d{6}\.(?:csv|txt)$`
- checkpoint 清理：`^stage1_(\d{8})\.db$`

---

## 6. 快速开始

```bash
pip install -r requirements.txt            # 或 pip install -e .
cp .env.example .env && vi .env            # 填 SFTP / 模型凭据（SQLite 无需凭据）

./run.sh                                  # 推荐：默认后台（DETACH=1），server(20087) + 常驻每日调度，不占终端
DETACH=0 ./run.sh                         # 临时回前台：实时看日志，Ctrl+C 联动停止两个子进程
RR_SERVER_PORT=8080 ./run.sh              # 端口由 env 配置，默认 20087；也可写进 .env
./run.sh serve                            # 只起查询 API（后台）
./run.sh schedule                         # 只起每日调度（后台）

python -m reject_reason --all             # 不用容器时，等价的双进程启动
python -m reject_reason                    # 常驻，每日 RR_UPDATE_HOUR:00 触发（本部署 18:00）
python -m reject_reason --once 20261201000000   # 立即跑一次
python -m reject_reason --cleanup-only    # 只做保留期清理（本地 + 远端 + 汇总库）
RR_RETENTION_DRY_RUN=true python -m reject_reason --cleanup-only
pip install -e ".[web]"                   # 仅查询 API 需要（fastapi / uvicorn / pydantic）
python -m reject_reason --serve           # 起查询 API，端口默认 20087，只要求 3 项 RR_MODEL_* 凭据
RR_STAGE1_DEADLINE_SECONDS=60 python -m reject_reason --once 20261201000000  # 演练：从启动算 60s 截止
RR_STAGE1_BUFFER_HOURS=2 python -m reject_reason   # 缓冲 2h：16:00 结束阶段一（18:00 触发时）
python -m unittest discover -s tests -v   # 全离线，不连任何外部服务
```

> 容器前置：`./run.sh` 执行 `docker run`，默认镜像名 `86_reject_reason:runtime`（`run.sh` 中 `IMAGE` 的默认值）；仓库提供 `Dockerfile`，但不含可直接 `docker load` 的镜像包，镜像须自行按 `how_to_run.txt` 第 5 节构建或由部署环境提供，否则 `./run.sh` 因镜像不存在而失败。不经容器时，安装 `requirements.txt` 后可直接用上面的 `python -m reject_reason ...` 命令启动。镜像责任人：<待指定>。

另有参数：`--port`（server 端口，优先级 `--port` > `RR_SERVER_PORT` > `PORT` > 默认 `20087`）、`--log-level INFO`（日志级别，默认 INFO）、`--env-file PATH`（指定 .env 路径，默认读项目根目录的 .env）、`--no-env-file`（完全忽略 .env，只使用进程环境变量）。

`run.sh` 默认 `DETACH=1`（`docker run -d`），执行后立即返回并打印容器 ID，不占用终端；用 `docker logs -f <容器ID>` 看日志、`docker stop <容器ID>` 停止（`--rm` 仅用于 `DETACH=0` 前台模式；后台容器由 `./run.sh stop` 归档日志后删除）。`DETACH=0 ./run.sh all` 可临时回到前台；`once` / `cleanup` / `test` / `shell` 未显式指定 `DETACH` 时仍自动保持前台，避免看不到执行结果或交互失效。

`run.sh` 固定容器名 `--name 86_reject_reason`（可用 `CONTAINER_NAME` 覆盖），后台模式不加 `--rm`；启动后按 `STARTUP_CHECK_SECONDS`（默认 3 秒）做秒退自检，失败时保留容器并把日志归档到 `output/run.log`（`RR_RUN_LOG` 可覆盖）。`./run.sh logs` 跟踪日志，`./run.sh stop` 归档日志后删除容器；再次启动会自动归档并清理上次退出的容器。

`--all` 会拉起两个独立进程：`--serve --host 0.0.0.0 --port <PORT>` 与常驻每日调度；父进程负责联动看护，任一退出或收到 SIGINT/SIGTERM 就停止另一个。两个进程共享同一份 `output/results.db`。

> **长驻自愈与日志有界**（`run.sh`）：后台的长驻模式（`all` / `serve` / `schedule`）带 `--restart unless-stopped`，进程意外退出由 Docker 拉起，启动自检会读 `RestartCount` 告警崩溃循环；同时加 `--log-opt max-size=10m --log-opt max-file=3` 限制容器 json-file 日志，`output/run.log` 超过 20 MiB 只保留最近一半。可分别用 `RESTART_POLICY` / `DOCKER_LOG_LIMIT=0` / `DOCKER_LOG_MAX_SIZE` / `DOCKER_LOG_MAX_FILE` / `RUN_LOG_MAX_BYTES` 调整；`--log-opt` 只对默认 `json-file` 驱动生效。一次性模式不加重启策略。

`.env` 由标准库加载，进程里已有的同名环境变量优先；`--once` 与每日调度模式下缺 6 个必填凭据时 `Settings.validate()` 报错退出（退出码 2），不会带空配置静默运行；`--serve` 只校验 3 项 `RR_MODEL_*`；`--cleanup-only` 以 `strict=False` 校验，不要求外部凭据。

> 运行约束：Python >= 3.9，单个业务进程内部为单进程 asyncio（`--all` 模式下 server 与调度是两个独立进程，各自单进程 asyncio）；调度时刻与文件名时间戳取进程本地时区；默认并发 8，TPM 有效额度 100000 × 0.9 = 90000 tokens/分钟。
> 调度进程启动时会先计算到当日 `RR_UPDATE_HOUR`:00 的等待秒数；若启动时刻已过该触发点则等待 0 秒、立即执行一次。
>
> **每轮的终止线由 `next_trigger(触发时刻, RR_UPDATE_HOUR)` 给出，即严格晚于当前时刻的下一个每日触发点**，不按「任务完成时刻 + 1 天」推算。
>
> 到触发点时：
> 1. 上一轮已结束 → 直接开启当天轮次；
> 2. 上一轮仍未结束 → 先置 `AbortSignal`（阻止 `asyncio.to_thread` 里的同步 SFTP / SQLite 继续发起新 IO），再 `cancel` 该轮 asyncio 任务；纯 async 的模型调用立即中断，同步 IO 最多给 5 秒收尾窗口，超时也直接开新轮；
> 3. 日期一律按**触发时刻**重新取 `YYYYMMDD000000`，绝不沿用上一轮日期；
> 4. 当天文件未就绪时按 `RR_RETRY_INTERVAL_SECONDS` 重试，但重试窗口不超过本轮终止线，到点即放手，不挤占下一天。
>
> **阶段一缓冲截止**：每轮另算 `stage1_deadline_at = trigger − RR_STAGE1_BUFFER_HOURS`，作为绝对时刻透传给 `DialogueAnalyzer`，由它换算成「从现在起还剩多少秒」的 `StageDeadline`。它不再从「本轮启动时刻」起算，因此重启、补跑、跨日都对齐到同一绝对时刻；绝对截止时刻之后才启动的轮次阶段一剩余秒数为 0，不消费新行。
>
> **输入长度约束**：阶段二分段 / 分层归纳的动态装桶、阶段一单条对话裁剪，统一按 `min(RR_MODEL_CONTEXT_WINDOW, RR_MODEL_MAX_INPUT_TOKENS)` 计算（默认 16384），详见第 4.1 节。
>
> 被抢占轮次的 checkpoint 中已落盘行保留，如需补跑可用 `--once YYYYMMDD000000`。

---

## 7. 配置要点

| 分组 | 变量 | 默认 |
| --- | --- | --- |
| 阶段一缓冲 | `RR_STAGE1_BUFFER_HOURS` / `RR_STAGE1_DEADLINE_SECONDS` | `4` / `0`（18:00 − 4h = 14:00 结束单条处理；秒级项 >0 时改为从启动算 N 秒用于演练） |
| 模型输入上限 | `RR_MODEL_MAX_INPUT_TOKENS` / `RR_MODEL_CONTEXT_WINDOW` | `16384` / `32768`（动态装桶取 `min`） |
| 失败补跑 | `RR_STAGE1_RETRY_ROUNDS` / `RR_STAGE1_RETRY_INTERVAL_SECONDS` | `2` / `15` |
| 阶段二 | 无独立硬截止 | 异常降级兜底，不阻断入库与回传 |
| 调度 | `RR_UPDATE_HOUR` / `RR_RETRY_INTERVAL_SECONDS` | `19` / `600`（本部署 `.env` 为 `18`） |
| 抢占收尾 | `CANCEL_SETTLE_SECONDS`（`scheduler.py` 常量） | `5`（被 cancel 轮次的最长等待，超时直接开新轮） |
| 并发 | `RR_MAX_CONCURRENCY` | `8` |
| 分块 | `RR_DIALOGUE_CHUNK_SIZE` / `RR_SUMMARY_CHUNK_SIZE` / `RR_INDUCTION_BATCH_SIZE` / `RR_DYNAMIC_CHUNKING` | `0` / `0` / `0` / `true` |
| 业务白名单 | `RR_BUSINESS_TYPES`（逗号分隔） | 内置 9 类并集 |
| 目录 | `RR_LOCAL_INPUT_DIR` / `RR_REMOTE_INPUT_DIR` / `RR_REMOTE_OUTPUT_DIR` | `inbox/` / 见模板 / 见模板 |
| SFTP / 本地 SQLite / 模型 | `RR_SFTP_*` / `RR_SQLITE_DB_PATH` / `RR_MODEL_*` | 见 `.env.example` |
| 保留期 | `RR_RETENTION_DAYS` / `RR_RETENTION_DRY_RUN` / `RR_REMOTE_RETENTION_ENABLED` | `30` / `false` / `true` |
| 查询 API / 一键启动 | `--serve` / `--all` / `--host` / `RR_SERVER_PORT`（兼容 `PORT`）/ `pip install -e ".[web]"` | 不开 / `run.sh` 默认开 / `0.0.0.0` / `20087` |

完整列表与取值范围见 `.env.example`；`Settings.from_env()` 用一张声明表集中读取环境变量（字段名 / 键 / 类型 / 默认值只写一次），`Settings.validate()` 会校验小时数、并发数、TPM 参数、上下文窗口、保留天数等。原先定义但从未生效的 `RR_STAGE2_DEADLINE_SECONDS` 已移除；旧 `.env` 里若仍保留该键会被安全忽略。

> 合法边界（`Settings.validate()`，见 `reject_reason/settings.py`）：`RR_UPDATE_HOUR` 0~23；`RR_STAGE1_BUFFER_HOURS` ∈ [0, 24)；`RR_STAGE1_DEADLINE_SECONDS` ≥ 0；`RR_STAGE1_RETRY_ROUNDS` ≥ 0；`RR_STAGE1_RETRY_INTERVAL_SECONDS` > 0；`RR_MAX_CONCURRENCY` ≥ 1；`RR_MODEL_TPM_LIMIT` > 0；`RR_MODEL_TPM_WINDOW_SECONDS` > 0；`RR_MODEL_TPM_SAFETY_RATIO` / `RR_MODEL_BUDGET_SAFETY_RATIO` ∈ (0, 1]；`RR_MODEL_TOKENS_PER_CHAR` > 0；`RR_MODEL_CONTEXT_WINDOW` > `RR_MODEL_MAX_OUTPUT_TOKENS` + 1024；`RR_MODEL_MAX_INPUT_TOKENS` ≥ 0（0 = 关闭输入硬顶），启用时须 > `RR_MODEL_MAX_OUTPUT_TOKENS` + 1024；`RR_MODEL_MAX_RETRIES` / `RR_MODEL_MAX_429_RETRIES` ≥ 0；`RR_RETENTION_DAYS` ≥ 1。超出时抛 `ConfigurationError`，`main()` 返回退出码 2。

> 外部凭据（属外部依赖）：`RR_SFTP_HOST` / `RR_SFTP_USER` / `RR_SFTP_PASSWORD` / `RR_MODEL_NAME` / `RR_MODEL_BASE_URL` / `RR_MODEL_KEY` 共 6 项，`.env.example` 中仅给出占位值。汇总结果存本地 SQLite 文件（默认 `output/results.db`，可用 `RR_SQLITE_DB_PATH` 指定），无需数据库主机 / 账号 / 密码。`--serve` 属例外：纯查询只读本地库，只需 3 项 `RR_MODEL_*`。获取渠道：<待部署环境提供>；责任人：<待指定>；缺失行为：`--once` 与每日调度模式下 `Settings.validate()` 抛 `ConfigurationError`，进程退出码 2；`--serve` 仅在 3 项 `RR_MODEL_*` 有缺失时抛该错误；`--cleanup-only` 不校验凭据。

> 上游数据文件（属外部依赖）：当日待处理文件 `F09174{YYYYMMDD}{HHMMSS}.csv` 位于 `RR_REMOTE_INPUT_DIR`，由上游按命名契约投放。获取渠道：<待部署环境提供>；责任人：<待指定>；缺失行为：`SftpGateway.fetch_daily()` 返回 `False`，`DailyScheduler` 每 `RR_RETRY_INTERVAL_SECONDS`（默认 600 秒）重试，当日不生成 WA0233 / WA0235。属外部依赖，不填臆造取值。

---

## 8. 降级与容错

- **模型单条失败**：客户端内指数退避重试；仍失败写 checkpoint 的 `failed`，做有限轮补跑；剩余行不阻塞 WA0233 交付。
- **阶段二模型失败**：该批建议降级为空，最终写「（本业务当日优化建议生成失败，请人工复核）」，WA0235 仍生成、仍入库、仍回传。
- **单个业务入库失败**：只记日志，其余业务继续；整体入库异常也不阻断回传。
- **WA0233 回传失败**：记日志后继续阶段二；`upload_summaries(include_detail=True)` 会补传 WA0233。
- **阶段一异常 / 0 行 / LLM 全挂**：降级为「0 行」结果，补 0 字节 WA0233 与同构占位 WA0235 后照常回传；`metrics` 记 `fallback_outputs` / `stage1_error` / `stage2_error`，不伪造明细、不入库占位业务。详见第 13 节。
- **阶段二异常**：`Pipeline` 捕获后按兜底产物继续回传。
- **回传拿不到文件**：网关抛 `FileNotFoundError` 而不是返回 0，`_safe` 如实记成失败并触发补传，指标不再出现「0 文件却显示上传成功」。
- **TPM 额度不足**：等待发生在锁外；期间其它请求仍可结算、退还额度并唤醒等待者，不会把整批并发串行化。
- **阶段二某段请求慢**：任务池单条完成即补位，慢请求只占一个槽位，不再拖住同批其它请求。
- **原子性**：取数 `.part`、明细 `.tmp`、回传 `.tmp` + `rename`，下游不会读到半文件。
- **模型输出格式不符**：`try_parse_model_json()` 按「原文 → 中文标点归一化 → 清理值内多余引号 → 重建缺引号的值」四级容错，可修复「字符串值不加引号 / 值内含未转义双引号 / 值跨行 / 尾随逗号」等常见畸形；阶段一提示词同时收紧 JSON 输出约束。修复后这类返回不再触发 `max_retries` 次模型重试与补跑，`_valid_single()` 校验侧与业务侧解析结果完全一致。彻底无法解析或缺少 `label_idx` / `analytical_process` 时仍按原逻辑重试，WARNING 额外带 `parse_err` 便于定位。

---

## 9. 测试

```bash
python -m unittest discover -s tests -v
```

覆盖：输入 6 列契约与 `\N` 归一化、WA0233 八列无表头 / 脱敏 / 顺序 / 空输入、WA0235 三段格式与样例复算、标签本地对齐、远端当天唯一文件发现、文件名戳唯一、SQLite checkpoint 续跑与物化、本地 SQLite 汇总库建表写入、查询 API 的写→读闭环（日期归一化 / 占比反向解析 / 跨业务加权 / NDJSON 协议 / 两个路由 / 库内保留期），以及**最关键的「阶段一截止后部分交付 → 回传 WA0233 → 阶段二仍执行并入库回传 WA0235」全链路回归**（用极短 deadline + 假客户端离线模拟 10 万条跑不完的情形）。

`tests/test_scheduler.py` 覆盖调度抢占：`next_trigger` 在跨日完成场景下仍指向当天 18:00、18:00 到点时终止上一轮并开启当天轮次、两轮正常完成时不在同一天重复跑、`AbortSignal` 在 SFTP / 回传边界生效、**处理途中被抢占后不物化 WA0233 且不回传任何文件**，以及每轮阶段一截止时刻为 14:00 的断言。

`tests/test_buffer_and_context.py` 覆盖：缓冲时间倒推的绝对截止（18:00 − 4h = 14:00）、旧键 `20 → 4` 自动换算、`--once` 退化为 20h 固定上限、绝对时刻 / 演练秒数 / 固定上限三者的优先级、14:00 后启动剩余秒数为 0；以及输入硬上限：`min(context_window, max_input_tokens)` 生效、下限保护不反超硬顶、超长单条被裁剪、**分段 + 多层归纳全链路实际发出的每条 prompt 粗估均 ≤ 16384**、`max_input_tokens=0` 可关闭约束。

`tests/test_optimizations.py` 覆盖本轮优化：TPM 限流锁外等待与结算唤醒、checkpoint WAL + 合并事务 + 输入行缓存、阶段一输入完整解析一遍且补跑不回读、阶段二有界任务池（并发上限 / 单条补位 / 结果顺序）、查询日期本地短路、配置声明表与 dataclass 默认值一致性。

`tests/test_model_output_format.py` 复现线上 `parsed_keys=[] parsed='{}'` 的畸形返回并回归修复：裸值 + 未转义引号 + 跨行、中文标点、代码块 / `<think>` 前缀、垃圾文本诊断、缺字段仍拒绝，以及 `ModelClient._response_content` 不再因该返回触发重试。

`tests/test_contracts.py` 的 WA0235 样例测试以当前样例为 golden：由首行推导基准宽度，校验分布块结构 / 降序 / 占比求和，并验证读侧 `stats_str2dict` 能从真实样例分布块（含被裁剪行尾的行）还原占比。

`tests/test_guarantees.py` 覆盖三条硬性保证：LLM 全挂 / 阶段一异常 / 硬截止 0 秒 / 阶段二异常四种极端都必出 WA0233 + WA0235、被抢占仍不落盘、回传指标真实性、4 万条缓存分批与补跑批大小有界、过期临时文件与 WAL 残留清理、连续 40 天目录文件数收敛、调度主循环单次异常自愈。

全部测试不连接 SFTP / 外部数据库服务 / 大模型（SQLite 落在临时目录，仍属离线）；需先装 `aiohttp` / `paramiko`，装了 `[web]` 与 `httpx` 后会额外跑 4 个真实路由测试。

成功信号：`python -m unittest discover -s tests -v` 退出码为 0、输出 `OK`，全量 **122 项全绿**。`curl http://localhost:20087/api/health` 返回 HTTP 200、`code=200`，并给出 `db_path` / `summary_rows` / `business_types`（端口由 `RR_SERVER_PORT` 决定，默认 20087）。`--once` 成功时 `output/` 下生成 `WA0233{date_str}.csv` 与每业务一份 `WA0235{YYYYMMDDHHMMSS}.txt`，`PipelineResult.metrics` 中 `detail_uploaded` / `summary_uploaded` 为 `True`。

> 样例口径：`io_samples/WA023520261122042929.txt` 由维护方手动调整，分布块第 12 行的**行尾填充空格被裁剪**，宽 83 而非基准 101。该样例是契约基准，测试以首行推导基准宽度，校验「不超过基准 + 左侧 60 字符标签区 / 分隔 / 行尾百分比结构完整」，并额外验证读侧 `stats_str2dict` 能从真实样例分布块还原占比。写侧 `BusinessSummarizer._distribution` 仍输出恒 101 字符行，两者兼容；请勿把样例改回去。

---

## 10. 兼容性说明

- 阶段一模型提示词要求直接返回 `label_idx`；若模型返回 `reject_reason` 自由文本，本地 `align_label()` 会兜底对齐到 28 类标准标签，无需改模型服务。

---

## 11. 查询 API

汇总库是 `output/results.db` 这个本地**文件**，不提供主机、端口和网络协议，因此两个 `rejectReasonEcho` 接口必须与写侧同处一个代码库 / 同一台机器直连该文件。

### 三条对齐的契约

| 契约 | 写侧 | 读侧 |
| --- | --- | --- |
| 表结构 | `daily_rejection_summary(date, type, number, text)` | `query_summaries` 取 `type, number, text`，按 `date` 过滤 |
| 正文分隔 | `_DISTRIBUTION_SEPARATOR = "\n\n" + "="*80 + "\n\n"` | `text.split("="*80)` 拆成「占比分布 / 优化建议」 |
| 占比行 | `f"{label:<60} {percent:^40}\n"`（基准 101 字符；行尾填充空格允许被裁剪，见第 9 节样例口径） | 按行尾 `xx.xx%` 正则取标签，不依赖总宽度 |

### 关键实现点

| # | 当前实现 |
| --- | --- |
| 1 | `normalize_date()` 把抽取日期统一成 8 位 `YYYYMMDD`，Prompt 的 OutputFormat 使用同一格式；库里 `date` 无横杠 |
| 2 | `sqlite3` 同步查询 + `asyncio.to_thread`，复用 `Settings.sqlite_path` |
| 3 | 问话里写明明确日期时由 `extract_date_locally()` 直接归一化（20xx 开头 + 真实日历校验），**零模型往返**；只有「昨天 / 那天」这类相对表述才走 `ModelClient.complete()` / `DATE_EXTRACT_PROMPT` / `parse_model_json()` |
| 4 | 业务类型读 `Settings.allowed_business_types`（默认 9 类，`RR_BUSINESS_TYPES` 可配） |
| 5 | 行尾百分比正则取标签 + 真实累加 |
| 6 | 全零时返回 `{}`，不触发除零 |
| 7 | `percent2number` 用 `round()`，不用 `int()` 截断 |
| 8 | `PRAGMA journal_mode=WAL` + `RetentionPolicy` 按库内 `date` 清理 |
| 9 | `--serve` 只校验 3 项 `RR_MODEL_*` |
| 10 | `/api/health` 为同步 `def` 路由，由 FastAPI 放线程池，不占事件循环 |

请求体 `{ "user_query": "..." }`、两个路径、`application/x-ndjson`、以及 `code/message/data{id,type,content,think}` 的行协议：每行一个完整 JSON，以 `\n` 结尾；`code=200`、`message="成功"`、`data.id=1`；`data.type=4` 且 `data.think=True` 为思考态（承载占比统计），`data.type=5` 且 `data.think=False` 为正式回答（承载各业务优化建议）；无建议数据时仍给一条 `type=5 / think=False` 的空内容收尾。

### 运行

```bash
curl -N -X POST http://localhost:20087/api/rejectReasonEchoAll \
  -H 'Content-Type: application/json' \
  -d '{"user_query": "帮我查下昨天的营销复盘分析报告"}'

curl -N -X POST http://localhost:20087/api/rejectReasonEchoOne \
  -H 'Content-Type: application/json' \
  -d '{"user_query": "查一下 2026-12-01 流量包的复盘"}'
```

`WAL + busy_timeout=30s` 保证 server 与调度两个进程共享同一个 `results.db` 时读写不互相阻塞。也可以只起 `--serve`、把调度交给外部定时任务（`./run.sh schedule`）。FastAPI/uvicorn 是**可选**依赖，不装它们时 `--once` / 调度 / `--cleanup-only` 完全不受影响（但 `--all` 的 server 子进程会因此退出）。

> 能力边界：本地文件库不提供跨机网络访问；若有跨机访问需求，需改用网络型数据库或加一层 API。

### 已知口径限制

- **EchoAll 是近似值**：库里只存了每个业务的占比，没有 WA0233 明细行。全量查询是用各业务 `number` 把占比还原成条数、累加后再算总体占比，两次取整会有累计误差，长尾标签更明显。
- **EchoOne 是精确值**：直接用库里存的该业务百分比，不经二次换算。
- 要拿到真正精确的全量占比，需要把明细落库（或给 `daily_rejection_summary` 加一列存原始 Counter），这会改变写侧契约，当前未做。
- 明确日期（`20261201` / `2026-12-01` / `2026年12月1日` 等）本地直接命中，不再等一次模型往返；相对日期仍由 LLM 抽取，解析失败会流式返回「请指定查询日期」。本地匹配比 `normalize_date()` 严格，不会把手机号或策略 id 误判为日期。

### 数据生命周期

`results.db` 不匹配 `WA0233/WA0235/stage1_` 的文件名正则，文件级清理不覆盖它；`RetentionPolicy` 按库内 `date < cutoff` 删除过期行，`--cleanup-only` 与 `RR_RETENTION_DRY_RUN=true` 同样生效，统计里多一项 `local_sqlite`。

---

## 12. 性能优化要点

| 层面 | 改动前 | 改动后 |
| --- | --- | --- |
| TPM 限流 | `acquire()` 持锁 `await sleep(wait)`，等待期间 `settle / acquire / penalize` 全被阻塞 | 锁内只算等待时长，**锁外等待**；`settle()` 退还额度后 `Event` 唤醒等待者 |
| checkpoint | 每批 `mark_done` + `mark_failed` 各一次 `commit()`（默认 FULL 同步） | 开 WAL + `synchronous=NORMAL`，`mark_batch()` 合并为**一次事务** |
| 阶段一输入 | 数总数 + 主轮 + 每轮补跑回读，完整解析 3~4 遍 | 一遍扫描同时计数 / 缓存 / 产出；补跑取 `stage1_input` 缓存。仅被硬截止截断时补一次轻量计数 |
| 阶段二内存 | `lines_by_business` 把所有明细行全量驻留 | WA0233 只读一遍，按业务溢出到临时 spool，之后流式分块消费，内存只随在途任务数 |
| 阶段二并发 | 业务间串行；批内凑满 `max_concurrency` 才 `gather`，最慢一条拖住整批 | 所有业务共用一个有界任务池，`FIRST_COMPLETED` 单条补位，结果按输入顺序返回 |
| 查询 API | 任何问话都发起一次模型抽日期；`health()` 是 `async def` 却同步查库 | 明确日期本地短路；`health()` 改同步 `def` 由 FastAPI 放线程池 |
| 配置与结构 | `from_env()` 四十多行 `integer/decimal` 样板；`complete_checked` 165 行；`PROJECT_ROOT` 两处定义；`RR_STAGE2_DEADLINE_SECONDS` 定义后从未使用 | 环境变量声明表驱动；模型客户端拆出 `_post_once` / `_response_content` / `_backoff_delay`；`PROJECT_ROOT` 单一来源；移除死配置 |

同口径离线基准（200 批 checkpoint 写入、0.6 秒 TPM 窗口、20 行输入）：`settle()` 阻塞 **0.550s → 0.000s**，checkpoint 写入 **0.196s → 0.007s**（`COMMIT` 400 → 200 次），输入完整解析 **2 遍 → 1 遍**。

---

## 13. 三条硬性保证与边界

详细审视过程、修复前反例与量化数据见交付的 `整体逻辑审视报告.md`。

| 保证 | 实现 | 边界 |
| --- | --- | --- |
| 长久运行 | 调度主循环 `try/except` 自愈 + 退避；容器 `--restart unless-stopped`；所有连接 / 临时目录均成对释放 | 同步 SFTP 线程无法强杀，靠中止信号 + 5 秒收尾；宿主机重启 / OOM 不在程序保证范围 |
| 每日必有回传文件 | 阶段一异常降级为 0 行；`_ensure_detail_csv` 补 0 字节 WA0233；`_ensure_summary_txt` 补同构占位 WA0235；回传拿不到文件抛异常而非静默返回 0 | 兜底表达「当日无有效明细」，不是伪造结果；占位不入库；SFTP 整体不可达时本地产物仍在、远端收不到，`metrics` 如实记失败 |
| 磁盘不无限增长 | 保留期按契约日期 + mtime 清理过期 `.part` / `.tmp` / `-wal` / `-shm`（含远端 `.tmp`）；输入缓存完成即释放；容器日志轮转、归档日志裁剪 | 依赖每轮收束后执行清理；`daily_rejection_summary` 用 DELETE 不 VACUUM，高水位不回收但 30 天滚动有界 |

几个可观测字段：`metrics` 里的 `fallback_outputs`、`stage1_error`、`stage2_error`、`detail_uploaded`、`summary_uploaded`。建议对 `fallback_outputs=True` 或任一回传为 `False` 配告警——降级现在看得见，但不会自动修复模型或输入。

