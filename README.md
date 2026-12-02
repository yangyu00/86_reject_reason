# 86_reject_reason

> 中国移动客服外呼场景下「客户拒绝原因」每日自动分析与优化建议服务。

一句话链路：**SFTP 当天唯一 F0917 文件 → 逐条大模型识别 → WA0233 并立即回传 → 按业务统计占比 + LLM 优化建议 → 每业务一份 WA0235 → 入库 + 回传**。

---

## 1. 当前实现要点

| 项目 | 当前实现 |
| --- | --- |
| 10 万条跑不完 | **20 小时硬截止**：终止阶段一，用已处理部分生成 WA0233 → 立即回传 → **无条件进入阶段二** |
| 单条处理成本 | **一次调用**直接出 `label_idx` + 分析过程，标签对齐为本地纯函数 |
| 10 万条内存 | SQLite checkpoint 边处理边落盘，`ORDER BY row_no` 流式物化，内存恒定 |
| 中间文件 | 分段建议与分层归纳都在内存完成 |
| 目录命名 | `inbox/`；`output/` |
| 阶段二统计 | 标准库 `csv` + `Counter` 流式统计 |
| 多业务文件名 | 一次分配互不冲突的秒戳，零覆盖 |
| 回传 | 拆成两次：WA0233 阶段一结束即传；WA0235 阶段二结束再传，失败还会补传 |
| 远端取数 | 按「当天日期 + 命名契约」发现**当天唯一**待处理文件，精确名优先 |
| 并发 | `max_concurrency` 全局信号量 + TPM 滑动窗口限流 |
| 凭据 | `.gitignore` 已忽略 `.env` |

阶段一状态由单一 `output/.state/stage1_YYYYMMDD.db` 持久化：已完成行同日重跑跳过模型调用不重复计费；失败行带 `attempts` 做有限补跑，剩余行留档供续跑，且**绝不阻塞当日交付**。

---

## 2. 目录结构

```
.
├── pyproject.toml / requirements.txt     # aiohttp / paramiko / PyMySQL
├── .env.example                          # 全部可覆盖项占位模板
├── .gitignore                            # 忽略 .env、inbox、output
├── README.md
├── io_samples/                           # 输入 / 输出对照样例
│   ├── F0917420261201000000.csv          # 上游：\t 分隔 6 列无表头 TSV
│   ├── WA023320261201000000.csv          # 明细：\t 分隔 8 列无表头
│   └── WA023520261122042929.txt          # 汇总：占比分布 + 分隔线 + 优化建议
├── inbox/                                # SFTP 拉回的当天输入（运行期生成）
├── output/                               # 唯一输出目录
│   ├── WA0233{YYYYMMDD000000}.csv
│   ├── WA0235{YYYYMMDDHHMMSS}.txt       # 每个业务类型一份
│   └── .state/stage1_{YYYYMMDD}.db      # 阶段一 checkpoint
├── reject_reason/
│   ├── __main__.py / scheduler.py        # CLI 与每日调度
│   ├── settings.py / models.py           # 配置与数据契约
│   ├── prompts/                          # Prompt 值对象、28 类标签、本地对齐
│   ├── infra/                            # 模型 / SFTP / MySQL / TPM 限流 / 保留期
│   ├── services/
│   │   ├── checkpoint.py                 # SQLite 状态
│   │   ├── analyzer.py                   # 阶段一（单次调用 + 20h 硬截止）
│   │   ├── summarizer.py                 # 阶段二（无 MIDDLE / 无 pandas）
│   │   ├── pipeline.py                   # 两次回传编排
│   │   └── token_budget.py               # token 预算装桶
│   └── utils/text.py                     # JSON 容错 / 脱敏 / 分块
└── tests/                                # 全离线单元测试
```

依赖方向严格自上而下，外部 IO 全部集中在 `infra/`，测试可注入假客户端离线跑通全链路。

---

## 3. 必须实现的三项功能

1. **SFTP 取数**：远端每天只生成一个待处理文件。`SftpGateway.fetch_daily()` 列出远端输入目录，按 `F09174{当天8位日期}{6位时间}.csv` 发现（精确文件名优先），落 `.part` 后原子替换到 `inbox/F09174{date_str}.csv`，并二次校验非空。未就绪时由 `DailyScheduler` 每 10 分钟重试。
2. **逐条分析 → WA0233 → 回传**：`DialogueAnalyzer` 对每条对话调一次大模型，产出「分析过程」和标准「拒绝原因」，写出 `output/WA0233{YYYYMMDD000000}.csv`，`Pipeline` 立刻调 `upload_detail()` 回传远端。
3. **占比 + 建议 → WA0235 → 入库 + 回传**：`BusinessSummarizer` 按业务类型统计拒绝原因占比，用 LLM 分段生成再分层归纳出优化建议，每个业务一份 `WA0235{YYYYMMDDHHMMSS}.txt`，批量写入 MySQL `ABtext`，最后 `upload_summaries()` 回传。

---

## 4. 核心机制：20 小时硬截止（必须优化点）

```
阶段一开始，StageDeadline(20h) 启动
   │
   ├─ 逐批从输入流取行（惰性，不预读全量）
   ├─ 每条：wait_for(单次模型调用, timeout=剩余时间)
   ├─ 成功 → checkpoint.mark_done(row_no)     ← 边跑边落盘
   ├─ 失败 → checkpoint.mark_failed(row_no)
   └─ 每批前后检查 deadline.expired()
          │
          ├─ 未到期 → 继续下一批；结束后做有限轮失败补跑（同样受截止约束）
          │
          └─ 到期 → 立即停止消费新行
                   ↓
              checkpoint.materialize() 按 row_no 流式写 WA0233（只含已处理行）
                   ↓
              Pipeline 立即回传 WA0233
                   ↓
              无条件进入阶段二：按已处理明细统计 / 建议 / 入库 / 回传 WA0235
                   ↓
              当日任务完成（metrics 标 partial=true、deadline_hit=true），休眠到次日
```

要点：

- 截止只约束**阶段一单条处理**，阶段二照常执行——这正是「终止后进入下一阶段」；
- 到点后**不再重试、不再等待**，`asyncio.wait_for` 会把在途单条调用按剩余时间截断；
- 部分交付时 WA0233 只含已处理行，保持输入相对顺序（行号不连续是预期行为）；
- `Stage1Outcome` 给出 `csv_path / total_rows / processed_rows / unprocessed_rows / partial / deadline_hit / duration_seconds / retry_rounds / business_types`；`PipelineResult.metrics` 给出 `total_rows / processed_rows / unprocessed_rows / partial / deadline_hit / stage1_duration_seconds / stage1_retry_rounds / summary_files / detail_uploaded / summary_uploaded`；调度层只打 WARNING，不反复重试当天；
- 配置：`RR_STAGE1_DEADLINE_HOURS=20`（默认 20 小时），`RR_STAGE1_DEADLINE_SECONDS>0` 可覆盖小时数用于压测/演练。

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

落盘内容 = `f"{日期}\t{业务类型}\t{body}"`；入库 `ABtext.text` 存的是 `body`（不含前缀），`number` 为该业务当日明细条数。业务类型取「当日实际明细 ∩ 白名单」，没有明细的业务不生成汇总。`io_samples/` 三份样例与程序产物同源，`tests/` 会逐段核验格式。

---

## 6. 快速开始

```bash
pip install -r requirements.txt            # 或 pip install -e .
cp .env.example .env && vi .env            # 填 SFTP / MySQL / 模型凭据
python -m reject_reason                    # 常驻，每日 19:00 触发
python -m reject_reason --once 20261201000000   # 立即跑一次
python -m reject_reason --cleanup-only    # 只做保留期清理
RR_RETENTION_DRY_RUN=true python -m reject_reason --cleanup-only
RR_STAGE1_DEADLINE_SECONDS=60 python -m reject_reason --once 20261201000000  # 演练 60s 截止
python -m unittest discover -s tests -v   # 全离线，不连任何外部服务
```

另有参数：`--log-level INFO`（日志级别，默认 INFO）、`--env-file PATH`（指定 .env 路径，默认读项目根目录的 .env）、`--no-env-file`（完全忽略 .env，只使用进程环境变量）。

`.env` 由标准库加载，进程里已有的同名环境变量优先；非 `--cleanup-only` 模式下缺 9 个必填凭据时 `Settings.validate()` 报错退出（退出码 2），不会带空配置静默运行；`--cleanup-only` 以 `strict=False` 校验，不要求外部凭据。

> 运行约束：Python >= 3.9，单进程 asyncio；调度时刻与文件名时间戳取进程本地时区；默认并发 8，TPM 有效额度 100000 × 0.9 = 90000 tokens/分钟。
> 调度进程启动时会先计算到当日 `RR_UPDATE_HOUR`:00 的等待秒数；若启动时刻已过该触发点则等待 0 秒、立即执行一次，随后休眠到次日触发点。

---

## 7. 配置要点

| 分组 | 变量 | 默认 |
| --- | --- | --- |
| 阶段一硬截止 | `RR_STAGE1_DEADLINE_HOURS` / `RR_STAGE1_DEADLINE_SECONDS` | `20` / `0` |
| 失败补跑 | `RR_STAGE1_RETRY_ROUNDS` / `RR_STAGE1_RETRY_INTERVAL_SECONDS` | `2` / `15` |
| 阶段二 | `RR_STAGE2_DEADLINE_SECONDS` | `0`（不限，异常降级） |
| 调度 | `RR_UPDATE_HOUR` / `RR_RETRY_INTERVAL_SECONDS` | `19` / `600` |
| 并发 | `RR_MAX_CONCURRENCY` | `8` |
| 分块 | `RR_DIALOGUE_CHUNK_SIZE` / `RR_SUMMARY_CHUNK_SIZE` / `RR_INDUCTION_BATCH_SIZE` / `RR_DYNAMIC_CHUNKING` | `0` / `0` / `0` / `true` |
| 业务白名单 | `RR_BUSINESS_TYPES`（逗号分隔） | 内置 9 类并集 |
| 目录 | `RR_LOCAL_INPUT_DIR` / `RR_REMOTE_INPUT_DIR` / `RR_REMOTE_OUTPUT_DIR` | `inbox/` / 见模板 / 见模板 |
| SFTP / MySQL / 模型 | `RR_SFTP_*` / `RR_MYSQL_*` / `RR_MODEL_*` | 见 `.env.example` |
| 保留期 | `RR_RETENTION_DAYS` / `RR_RETENTION_DRY_RUN` / `RR_REMOTE_RETENTION_ENABLED` | `30` / `false` / `true` |

完整列表与取值范围见 `.env.example`；`Settings.validate()` 会校验小时数、并发数、TPM 参数、上下文窗口、保留天数等。

> 外部凭据（属外部依赖）：`RR_SFTP_HOST` / `RR_SFTP_USER` / `RR_SFTP_PASSWORD` / `RR_MYSQL_HOST` / `RR_MYSQL_USER` / `RR_MYSQL_PASSWORD` / `RR_MODEL_NAME` / `RR_MODEL_BASE_URL` / `RR_MODEL_KEY` 共 9 项，`.env.example` 中仅给出占位值。获取渠道：<待部署环境提供>；责任人：<待指定>；缺失行为：非 `--cleanup-only` 模式下 `Settings.validate()` 抛 `ConfigurationError`，进程退出码 2。

---

## 8. 降级与容错

- **模型单条失败**：客户端内指数退避重试；仍失败写 checkpoint 的 `failed`，做有限轮补跑；剩余行不阻塞 WA0233 交付。
- **阶段二模型失败**：该批建议降级为空，最终写「（本业务当日优化建议生成失败，请人工复核）」，WA0235 仍生成、仍入库、仍回传。
- **单个业务入库失败**：只记日志，其余业务继续；整体入库异常也不阻断回传。
- **WA0233 回传失败**：记日志后继续阶段二；`upload_summaries(include_detail=True)` 会补传 WA0233。
- **阶段二异常**：`Pipeline` 捕获后仍扫描磁盘上已生成的 WA0235 并回传。
- **原子性**：取数 `.part`、明细 `.tmp`、回传 `.tmp` + `rename`，下游不会读到半文件。

---

## 9. 测试

```bash
python -m unittest discover -s tests -v
```

覆盖：输入 6 列契约与 `\N` 归一化、WA0233 八列无表头 / 脱敏 / 顺序 / 空输入、WA0235 三段格式与样例复算、标签本地对齐、远端当天唯一文件发现、文件名戳唯一、SQLite checkpoint 续跑与物化，以及**最关键的「20 小时硬截止后部分交付 → 回传 WA0233 → 阶段二仍执行并入库回传 WA0235」全链路回归**（用极短 deadline + 假客户端离线模拟 10 万条跑不完的情形）。全部测试不连接 SFTP / MySQL / 大模型。

---

## 10. 兼容性说明

- 阶段一模型提示词要求直接返回 `label_idx`；若模型返回 `reject_reason` 自由文本，本地 `align_label()` 会兜底对齐到 28 类标准标签，无需改模型服务。
