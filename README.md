# 86_reject_reason（重构版）

> 中国移动客服外呼场景下「客户拒绝原因」每日自动分析与优化建议服务。

## 1. 架构分层

```
配置/契约   settings.py · models.py
    ↓
提示词     prompts/        四个显式导出的 Prompt 值对象 + 28 类标准标签
    ↓
基础设施   infra/          ModelClient（大模型）· TPMLimiter（按量限流）· SftpGateway（取数/回传）· ResultRepository（入库）
    ↓
业务服务   services/       DialogueAnalyzer（阶段一）· BusinessSummarizer（阶段二）· Pipeline（编排）
    ↓
调度入口   scheduler.py · __main__.py    每日触发 / `--once` 单次执行
```

依赖方向严格自上而下：业务层只依赖「接口形状」，外部 IO 全部集中在 `infra/`，因此单元测试可以注入假客户端离线运行。

```
SFTP 当日对话文件 → 逐条拒绝原因识别 → 标签重定位 → 号码脱敏 → 明细 CSV
                                      → 按业务统计占比 + 分层归纳优化建议 → 汇总 TXT / MySQL → 回传 SFTP
```

## 2. 目录结构

```
.
├── pyproject.toml / requirements.txt    # 依赖与包元数据
├── .env                                 # 运行配置（RR_* 键值，启动自动加载）
├── .env.example                         # 全部可覆盖项的占位模板
├── README.md
├── io_samples/                          # 输入 / 输出对照样例
│   ├── F0917420261201000000.csv         # 上游标准：\t 分隔的 6 列无表头 TSV
│   ├── WA023320261201000000.csv         # 输出标准：\t 分隔的 8 列无表头明细
│   └── WA023520261122042929.txt         # 汇总输出标准：占比分布 + 分隔线 + 优化建议
├── reject_reason/
│   ├── __main__.py                      # CLI 入口
│   ├── dotenv.py                        # 标准库 .env 加载（不引入新依赖）
│   ├── settings.py                      # 配置对象 + 路径工厂
│   ├── models.py                        # 跨层数据契约（不可变值对象）
│   ├── logging_conf.py                  # 统一日志
│   ├── prompts/                         # 提示词（纯数据，无副作用）
│   │   ├── base.py                      # Prompt 值对象
│   │   ├── rejection_reason.py          # 28 类标签 + 单条识别
│   │   ├── label_retarget.py            # 标签重定位
│   │   ├── product_opt_part.py          # 分块优化建议
│   │   └── product_opt_sum.py           # 分层归纳
│   ├── infra/                           # 外部 IO
│   │   ├── model_client.py
│   │   ├── rate_limiter.py              # TPM 自适应限流器
│   │   ├── sftp_client.py
│   │   ├── mysql_repository.py
│   │   └── retention.py                 # 保留期清理（本地 + 远端）
│   ├── services/                        # 业务编排
│   │   ├── analyzer.py
│   │   ├── summarizer.py
│   │   ├── pipeline.py
│   │   ├── token_budget.py              # 上下文/TPM 预算与贪心装桶
│   │   ├── failure_queue.py             # 失败行 JSONL 队列
│   │   └── progress.py                  # 逐行进度文件
│   ├── scheduler.py                     # 每日调度
│   └── utils/text.py                    # JSON 容错解析 / 脱敏 / 序列分块 / 惰性分批
└── tests/                               # 离线单元测试
    ├── test_refactor.py                 # 各层单元与流程回归
    ├── test_io_samples.py               # 基于 io_samples/ 三份样例的契约核验
    └── test_optimizations.py            # 预算分桶 / 失败队列 / 重试补跑 / 清理 / 动态分段
```

`.idea/`（IDE 配置）随仓库提供，`.gitignore` 已将其忽略；`.env` 随仓库提供，未加入 `.gitignore`。

## 3. 快速开始

```bash
pip install -r requirements.txt          # 或 pip install -e .
python -m reject_reason                  # 常驻服务，每日 19:00 触发，自动读项目根 .env
python -m reject_reason --once 20261201000000   # 立即跑一次（输入需已在 avl_origin/）
python -m reject_reason --log-level DEBUG
python -m reject_reason --env-file /path/to/other.env   # 指定其他配置文件
python -m reject_reason --no-env-file                   # 只用进程环境变量
```

`.env` 已随仓库提供，无需先复制模板。加载规则：**进程里已存在的同名环境变量优先**，临时覆盖不用改文件，例如 `RR_UPDATE_HOUR=21 python -m reject_reason`。加载由 `dotenv.py` 用标准库完成，不新增依赖；日志只打印加载了几个键，不打印任何值。缺项时仍会报错退出（退出码 2），不会带着空配置静默运行。

> 依赖基线：`requirements.txt` 为 aiohttp>=3.8、pandas>=1.5、paramiko>=2.12、PyMySQL>=1.0（`pip install -r requirements.txt` 或 `pip install -e .` 安装）；`pyproject.toml` 要求 Python >=3.9。

> 运行约束：Python `>=3.9`（`pyproject.toml`），单进程常驻 `asyncio` 事件循环；调度时刻与文件名时间戳取进程本地时区（`datetime.now()`），`RR_UPDATE_HOUR=19` 即本地 19:00；并发上限由 `RR_MAX_CONCURRENCY` 控制（默认 8）。

## 4. 配置

所有可变项通过 `RR_*` 环境变量注入，启动时由 `apply_env_file()` 从项目根 `.env` 补齐，`Settings.from_env()` 统一构造；路径、前缀、分块大小、TPM 限流参数全部是 `Settings` 的字段，测试可直接构造自定义实例。

| 分组 | 变量 | 默认值 |
| --- | --- | --- |
| 调度 | `RR_UPDATE_HOUR` / `RR_RETRY_INTERVAL_SECONDS` | `19` / `600` |
| TPM 限流 | `RR_MODEL_TPM_LIMIT` / `RR_MODEL_TPM_SAFETY_RATIO` / `RR_MODEL_TOKENS_PER_CHAR` / `RR_MODEL_MAX_429_RETRIES` | `100000` / `0.9` / `1.0` / `3` |
| 并发 | `RR_MAX_CONCURRENCY` | `8` |
| 分块 | `RR_DIALOGUE_CHUNK_SIZE` / `RR_SUMMARY_CHUNK_SIZE` / `RR_INDUCTION_BATCH_SIZE` | `0` / `0` / `0` |
| SFTP | `RR_SFTP_HOST/PORT/USER/PASSWORD`、`RR_REMOTE_INPUT_DIR`、`RR_REMOTE_OUTPUT_DIR` | 主机/账号/口令无默认且 `Settings.validate()` 必填；端口默认 `22`；两个远端目录分别默认 `/ftpdata2/data_reverse/wangsi/app_file`、`/bassgpfs2/data_reverse/wangsi`，不填即用默认值（不在必填列表） |
| MySQL | `RR_MYSQL_HOST/PORT/USER/PASSWORD/DB` | 端口默认 `3306`，库默认 `reject_reason`；主机/账号/口令无默认且 `Settings.validate()` 必填 |
| 大模型 | `RR_MODEL_NAME/BASE_URL/KEY/TIMEOUT_SECONDS/VERIFY_SSL` | 超时 120s，默认不校验 SSL |

> **取值范围与校验**：`Settings.validate()` 还校验 `RR_UPDATE_HOUR` 在 0~23、`RR_MODEL_TPM_LIMIT` > 0、`RR_MODEL_TPM_WINDOW_SECONDS` > 0、`RR_MODEL_TPM_SAFETY_RATIO` 与 `RR_MODEL_BUDGET_SAFETY_RATIO` 在 (0, 1]、`RR_MODEL_TOKENS_PER_CHAR` > 0、`RR_MODEL_CONTEXT_WINDOW` > `RR_MODEL_MAX_OUTPUT_TOKENS` + 1024、`RR_MODEL_MAX_RETRIES` 与 `RR_MODEL_MAX_429_RETRIES` 非负、`RR_MAX_FILE_PROCESS_SECONDS` > 0、`RR_FAILURE_RETRY_INTERVAL_SECONDS` > 0、`RR_RETENTION_DAYS` >= 1；不满足抛 `ConfigurationError`（`settings.py` 的 `validate()`）。

**TPM 自适应限流**：`infra/rate_limiter.py` 维护一个 60 秒滑动窗口，有效额度 = `RR_MODEL_TPM_LIMIT × RR_MODEL_TPM_SAFETY_RATIO`（默认 100000 × 0.9 = 90000 tokens/分钟）。每次请求前按 `len(system + user) × RR_MODEL_TOKENS_PER_CHAR + RR_MODEL_RESERVE_OUTPUT_TOKENS` 预估并原子预约；窗口不足时只等到最早一批预约过期——短块零等待、长块自动多等。响应带 `usage` 时按真实 `total_tokens` 结算（高估退还、低估补记）；服务端仍返回 429 时按 `Retry-After` / 指数退避重试，并在窗口内插入惩罚事件。内网模型 tokenizer 未知，故用「字符比粗估 + 安全系数 + 实测校正」三重保险；若 429 仍频繁，调大 `RR_MODEL_TOKENS_PER_CHAR` 或调小 `RR_MODEL_TPM_SAFETY_RATIO`。窗口长度、输出预留、退避基数分别由 `RR_MODEL_TPM_WINDOW_SECONDS` / `RR_MODEL_RESERVE_OUTPUT_TOKENS` / `RR_MODEL_RETRY_429_BASE_SECONDS` 调整（默认 60s / 1024 / 2s）。

> **外部依赖（属外部依赖）**：`Settings.validate()` 的 9 个必填键 `RR_SFTP_HOST` / `RR_SFTP_USER` / `RR_SFTP_PASSWORD` / `RR_MYSQL_HOST` / `RR_MYSQL_USER` / `RR_MYSQL_PASSWORD` / `RR_MODEL_NAME` / `RR_MODEL_BASE_URL` / `RR_MODEL_KEY` 需由部署方提供；获取渠道：<待填写>，责任人：<待填写>。`RR_SFTP_PORT` / `RR_MYSQL_PORT` / `RR_MYSQL_DB` 与 `RR_REMOTE_INPUT_DIR` / `RR_REMOTE_OUTPUT_DIR` 有默认值，换环境时按需覆盖。`.env.example` 为同名占位模板，不提供真实取值。缺项时 `Settings.validate()` 抛 `ConfigurationError`，`main()` 返回退出码 2。

> **配置来源**：所有凭据只从 `RR_*` 环境变量读取，源码中不保留任何明文。`.env.example` 是同名占位模板，换环境时复制覆盖即可。`RR_MODEL_VERIFY_SSL=true` 可启用证书校验（内网自签场景默认关闭）。
>
> **注意**：`.env` 内含内网地址与明文凭据，且未加入 `.gitignore`。若仓库日后要公开或共享给外部，请先删掉该文件、把 `.env` 加回忽略规则，并轮换其中密钥。

## 5. 数据契约（F0917 / WA0233 / WA0235）

**输入标准：`io_samples/F0917420261201000000.csv`（F0917）**。运行时取 `avl_origin/F09174{YYYYMMDD000000}.csv`（后缀由 `Settings.input_suffix` 指定）。**文件名后缀虽为 `.csv`，内容仍是制表符 `\t` 分隔、无表头的 TSV，不是逗号分隔的 CSV**，不要因为后缀就改用 `sep=","`。输入固定为 **6 列**（UTF-8、无表头，样例即 10 条记录）：

| 列位 | 0 | 1 | 2 | 3 | 4 | 5 |
| --- | --- | --- | --- | --- | --- | --- |
| 含义 | 手机号 | 用户对话 | 客服对话 | 业务类型 | 日期 | 策略id |

- 空值标记为 `\N`，读取时归一化为空串。
- **只认这一种 6 列形态**：列数不是 6 时直接报错，避免把新增列错当成业务类型；不再兼容 4 列 / 8 列等历史形态。列名与列数由 `reject_reason/models.py` 的 `INPUT_COLUMNS` 唯一定义，列数校验与 `\N` 归一化集中在 `reject_reason/services/analyzer.py` 的 `normalize_input_row`：主流程用标准库 `csv` 逐行流式读取（`iter_input_records`），不做 dtype 推断、不解释表头、空行自动跳过。
- 远端目录 `/ftpdata2/data_reverse/wangsi/app_file`。

`io_samples/` 里样例的 10 条记录（截图为终端折行后的显示，长对话取可辨识片段，数字串个别位以原始输入文件为准）：

| # | 手机号 | 业务类型 | 日期 | 策略id |
| --- | --- | --- | --- | --- |
| 1 | 18769794521 | 升档融权益 | 26112511191288520846748 | 1396081 |
| 2 | 15864824360 | 流量包 | 26112309014779720833869 | 1402802 |
| 3 | 13963261882 | 中高端风险修复 | 26112611145305820827588 | 1393667 |
| 4 | 18954085612 | 中高端风险修复 | 6112412173267320830002 | 1396888 |
| 5 | 13563297005 | 流量包 | 26112414182070720884788 | busi_1110 |
| 6 | 15908927697 | 套餐升档 | 26112517042361020851111 | 1373231 |
| 7 | 15865725911 | 套餐升档 | 26112516043913620826663 | busi_1111 |
| 8 | 15863470164 | 套餐升档 | 26112716040621920821066 | 1378198 |
| 9 | 15154120203 | 套餐升档 | 26112516081445320877554 | 1372040 |
| 10 | 19558697087 | 套餐升档 | 261127091426734200800382 | 136489 |

手动核验（把样例拷进 `avl_origin/` 即可作为当日输入直接跑）：

```bash
cp io_samples/F0917420261201000000.csv avl_origin/
python - <<'PY'
from pathlib import Path
from reject_reason.services.analyzer import iter_input_batches

batches = list(iter_input_batches(Path("io_samples/F0917420261201000000.csv"), 10))
print(len(batches), len(batches[0]))        # 1 10
print(batches[0][0].business_type)          # 升档融权益
print(batches[0][0].seat_text == "")        # True：\N 已归一化为空串
PY
```

**输出标准：`io_samples/WA023320261201000000.csv`（WA0233）**。它是单条分析（阶段一）结束后的明细，固定 **8 列**、制表符分隔、**无表头**，列顺序由 `AnalysisResult.COLUMNS` 唯一定义：`手机号 / 用户对话 / 客服对话 / 分析过程 / 拒绝原因 / 业务类型 / 日期 / 策略id`。它与输入样例逐行对应，可直接核验：

- `手机号 / 业务类型 / 日期 / 策略id` 原样透传，10 行与输入一一对应；
- `用户对话 / 客服对话` 中的号码被脱敏为 `****`；
- 新增 `分析过程`（模型给出的判定依据）与 `拒绝原因`（如 `短秒挂机`、`表示流量够用`）两列；首行客服对话为 `\N`、无有效对话，故分析过程为空。

> **无表头契约**：输出样例与 `output/WA0233*.csv` 程序产物一致，均为制表符分隔、**无表头**的 8 列数据。写入侧用标准库 `csv.writer`，它本身没有 header 概念，第一行必然是记录；输出流只在真正要写第一行时才打开，不预创建空文件。按列名读取时必须显式 `header=None, names=AnalysisResult.COLUMNS`；若沿用默认 `header='infer'`，会把第一条记录误当成表头（10 行变 9 行、列名变成手机号）。输入侧的 `\N` 在读取时归一化为空串，因此程序产物首行的客服对话列是空串；输出样例沿用上游原始 `\N` 字面值，两者列顺序与字段透传规则一致，逐字以原始 WA0233 文件为准。

> **空输入**：当日输入 0 条记录时不生成明细文件（也就不产生 0 字节占位文件）；阶段二 `BusinessSummarizer._read_details` 与 SFTP 回传都按「文件不存在」兜底。同日重跑按 `row_no` 排序一次性物化明细（先写 `.tmp` 再 `os.replace` 原子替换），不会追加重复数据。

**汇总输出标准：`io_samples/WA023520261122042929.txt`（WA0235）**。它是阶段二对**单个业务类型**的汇总 TXT，文件名 `WA0235{YYYYMMDD}{HHMMSS}.txt`，后 6 位是写文件时的时分秒，与 `MIDDLE_{YYYYMMDDHHmmss}.ndjson` 同戳。整份文件是纯文本、无表头、**末尾无换行**，由 `BusinessSummarizer.run()` 分三段拼成：

| 段 | 内容 | 代码来源 |
| --- | --- | --- |
| ① 前缀 + 占比分布 | 首行以 `日期\t业务类型\t` 开头，紧接占比最高的拒绝原因行；之后每行一个拒绝原因 | `_write_distribution()`：`(data["拒绝原因"].value_counts() / len(data)).apply(format(".2%"))`，按 `f"{label:<60} {percent:^40}\n"` 写出 |
| ② 分隔 | 分布块后 **2 个空行** + `80` 个 `=` + **1 个空行** | `_write_distribution()` 末尾 `file.write("\n\n" + "=" * 80 + "\n\n")` |
| ③ 优化建议 | 分层归纳后的模型原文（markdown 结构由模型决定），原样追加、不改写 | `_induce()` 返回值经 `txt_path.open("a")` 追加 |

- 分布行固定 **101 个字符宽**：标签左对齐占 60、1 个空格、百分比在 40 宽内居中，行尾因此带约 17 个空格。`{label:<60}` 按 Python 字符数补齐，而中文在终端占双列，所以 `cat` 出来各百分比的横向落点会随标签长度浮动、看起来像错列，那是排版效果不是数据错位；末尾若像截图那样没显示百分比，是终端折行/裁切，文件里每行都有。
- `value_counts()` 默认降序，同占比按首次出现顺序；占比分母是**该业务当日明细条数**，不是全量明细。标签取自 28 类标准标签。
- 最终落盘 = `f"{日期}\t{业务类型}\t{body}"`，`body` 是上面三段（不含前缀）。所以**首行是「前缀 + 分布第一行」，没有独立的前缀行**。
- 入库 `ABtext.text` 存的是 `body`（**不含** `日期\t业务类型\t` 前缀），`number` 为该业务当日明细条数；模型原文无尾换行时文件末尾也没有换行。
- 当日该业务 0 条明细时，分布块只写「（当日无数据）」；回传按 `WA0235{YYYYMMDD}*.txt` 通配上传当日全部汇总。

> **三份样例的批次关系**：F0917 / WA0233 是同一批 20261201 的输入与明细，可逐行对照；WA0235 取自 20261122 FTTR 业务的真实运行产物形态（占比与建议正文），只用于展示汇总格式，与前两份**不构成同一批次**。样例由 `BusinessSummarizer` 真实代码生成，占比合计 100.00%，`tests/test_io_samples.py` 会逐段核验其格式。

**程序输出产物**：

| 产物 | 约定 |
| --- | --- |
| `output/WA0233{YYYYMMDD000000}.csv` | 明细（输出标准同 `io_samples/WA0233*.csv`），`csv.writer` 流式写出、制表符分隔、**无表头**，8 列，列顺序：手机号 / 用户对话 / 客服对话 / 分析过程 / 拒绝原因 / 业务类型 / 日期 / 策略id；手机号 / 日期 / 策略id 原样透传，对话文本做号码脱敏；当日无记录时不生成 |
| `output/WA0235{YYYYMMDDHHmmss}.txt` | 单业务汇总（格式见 `io_samples/WA023520261122042929.txt`），正文 = 各拒绝原因占比分布 + 80 个 `=` 分隔线 + 归纳后的优化建议；首行以 `日期\t业务类型\t` 开头，末尾无换行；每个业务类型一份 |
| `output/MIDDLE_{YYYYMMDDHHmmss}.ndjson` | 中间产物，每行 `{"ai_result": "..."}` |
| MySQL `ABtext` | `id int AUTO_INCREMENT PRIMARY KEY` / `date date NOT NULL` / `type varchar(50) NOT NULL` / `number int NOT NULL` / `text text NOT NULL`，`ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`；`save()` 每次执行 `CREATE TABLE IF NOT EXISTS` 自动建表 |
| 回传 | `/bassgpfs2/data_reverse/wangsi`，上传明细 CSV + 当日全部 `WA0235{YYYYMMDD}*.txt` |

业务白名单：`升档融权益 / 流量包 / 中高端风险修复 / 套餐升档`（改版后输入文件的口径）与 `模组升档 / 宽带新装 / 修复 / 宽带提速 / FTTR`（历史口径）取并集，见 `settings.py` 的 `DEFAULT_BUSINESS_TYPES`。28 类标准标签原文保留在 `reject_reason/prompts/rejection_reason.py`。

> 汇总业务类型取「当日明细收集到的业务类型」与白名单的交集；未收集到任何业务类型时按全量白名单汇总，交集为空时不生成汇总。

## 6. 当前实现约束

| 当前实现约束 |
| --- |
| 标准包结构 + `python -m reject_reason` |
| 显式导出的 `Prompt` 值对象，`render()` 带命名参数，IDE 可跳转、可类型检查 |
| 4 个纯数据模块，共用 `reject_reason/prompts/base.py` 中的 `Prompt` 定义 |
| 日期显式传参，`DailyScheduler` 持有运行状态，无跨协程隐式共享 |
| `Pipeline.run()` 线性编排；回传为流程最后一步 |
| 统一 `logging`，模型原文仅 DEBUG 输出 |
| 异常向上抛出，调度层显式记录失败且不回传 |
| 同步 `paramiko` / `pymysql` 由 `asyncio.to_thread` 包裹 |
| `ModelClient` 复用 `ClientSession`；MySQL 每次 `save()` 新建连接并关闭；超时/状态码统一处理 |
| 模型调用统一经 `TPMLimiter`：滑动窗口预约 / usage 结算 / 429 退避，业务层无固定 sleep |
| TPM 参数集中在 `ModelSettings` |
| 阶段一用标准库 `csv` 流式读 + `csv.writer` 惰性写：不预创建空文件、无表头天然成立；`pandas` 只保留在阶段二统计与离线测试 |
| `DialogueAnalyzer` / `BusinessSummarizer` 各司其职：流式分批用 `batched()`，序列分块仍用 `chunked()` |
| `requirements.txt` / `pyproject.toml` / `.gitignore` / `.env.example` 齐备 |


## 7. 边界处理

1. **JSON 容错解析**：按候选优先级依次尝试，任一候选解析为 dict 即返回。
2. **字符串值内多余引号**：清理多余引号，同时保留 `"键": "值"` 结构。
3. **标签重定位**：仅接受 `1 <= label_idx <= len(LABELS)`（当前 28），越界或无法解析时保留原标签。
4. **空业务分支**：某业务当天 0 条时写「（当日无数据）」并跳过建议归纳，其余业务照常处理。
5. **单业务入库失败**：单条入库异常记录日志后继续，其余业务不受影响。
6. **失败不回传**：只有完整成功才回传，失败留在下一轮调度或人工介入。
7. **限流失败兜底**：无 `usage` 字段或调用异常时保留原预估不退还；主流程用 `batch_checked` 判定单条失败，重试耗尽写入 `output/.state/FAILED_{YYYYMMDD}.jsonl` 并在时限内补跑，队列清空前不物化明细、不回传；兼容接口 `complete` / `batch` 仍返回空串兜底。

> 运行约束：输入为空/缺失时每 10 分钟重试取数；当天成功后直接休眠到次日 19:00；业务类型与白名单取交集（交集为空时不生成汇总）；所有模型调用统一经 TPM 自适应限流器（按用量预约、按真实 usage 结算、429 退避），不再按块固定等待 30 秒。

## 8. 测试

```bash
python -m unittest discover -s tests -v
```

测试覆盖 JSON 容错解析、脱敏、提示词渲染、路径契约、调度时刻计算、TPM 限流器窗口预约/真实用量结算/429 退避、输入固定 6 列契约（F0917）与非 6 列报错、`\N` 归一化、`batched()` 惰性与流式分批跳过空行、基于 `io_samples/` 三份样例的契约核验（F0917 输入六列、WA0233 明细八列：列顺序、字段透传、脱敏、无表头；WA0235 汇总：文件名、`日期\t业务类型\t` 前缀、101 字符分布行、占比降序且合计 100%、80 个 `=` 分隔线、建议正文、末尾无换行，并用 `_write_distribution()` 复算格式一致性），以及用假模型客户端跑通的阶段一流程与「产物首行不是表头」「空输入不生成明细」「同日重跑不追加」「含引号/制表符字段往返」回归校验和「空业务不崩」的阶段二分支，**不连接任何外部服务**。

> 真实链路验收：`python -m reject_reason --once YYYYMMDD000000` 退出码 0、日志出现 `处理完成` 与 `回传完成`、`output/` 下生成 `WA0233*.csv` / `WA0235*.txt` / `MIDDLE_*.ndjson`、MySQL `ABtext` 新增当日记录、SFTP 远端目录出现回传文件。

---

## 9. v0.3 优化（保留期 / 时限 / 失败补跑 / 动态分段）

链路：SFTP 当日 F0917 → DialogueAnalyzer → BusinessSummarizer → WA0233 / WA0235 → 回传。

| 优化点 | 做法 |
| --- | --- |
| 定时清理（默认保留 30 天） | `RetentionPolicy` 在常驻启动、每日任务结束、`--once` 结束、`--cleanup-only` 时清理本地 `avl_origin/`、`output/`、`output/.state/` 及 SFTP 输入/回传目录中**匹配命名契约且文件名日期早于保留期**的文件；无法解析日期、当天/未来、临时文件不删；支持 dry-run 与远端开关 |
| 单文件最大处理时间 | `RR_MAX_FILE_PROCESS_SECONDS` 覆盖首次处理 + 全部失败补跑，连模型调用也用剩余时间做硬超时；超时抛 `ProcessingDeadlineExceeded`，不汇总、不回传 |
| 模型失败重试与补跑 | 429 / 5xx / 超时 / 空返回 / JSON 不合规统一指数退避重试；重试耗尽写 `output/.state/FAILED_{YYYYMMDD}.jsonl`，在时限内按退避间隔**不断补跑直到文件清空**；进度文件保存已成功行，跨轮次只重跑失败行；队列非空绝不回传 |
| 动态分段汇总 | 不再固定 100 条：按 `(上下文窗口 - 输出预留 - system - 模板) × 安全系数` 与 TPM 窗口额度算 token 预算，按每条实际长度贪心装桶；阶段一分批、阶段二分段、分层归纳全部动态化。旧分块尺寸保留为条数硬上限，默认 `0`（不限） |
| 顺带加固 | SFTP 取数落 `.part`、回传先 `.tmp` 再 `rename`（原子、可覆盖）；`Pipeline` 双保险「不完整不回传」；`PipelineResult.metrics` 带明细行数/汇总份数/补跑轮数/耗时；`--cleanup-only` 与 `strict=False` 配置校验 |

**实现精度（按代码事实，供从 0 重建时照写）**：

**① 保留期清理（`reject_reason/infra/retention.py`）**：`RetentionPolicy` 在常驻启动、每日任务结束（无论成功失败，由 `DailyScheduler._process_date()` 的 `finally` 触发）、`--once` 结束、`--cleanup-only` 时各执行一次。清理对象按命名契约分区域：

| 区域 | 清理对象 |
| --- | --- |
| `avl_origin/` | `F09174{YYYYMMDDHHMMSS}.csv` |
| `output/` | `WA0233*.csv` / `WA0235*.txt` / `MIDDLE_*.ndjson` |
| `output/.state/` | `FAILED_*.jsonl` / `WA0233_*.ndjson`（续跑状态） |
| SFTP 输入目录 | 同 F0917 命名契约 |
| SFTP 回传目录 | 同 WA0233 / WA0235 命名契约 |

安全边界：`file_date()` 只用文件名中的 8 位日期解析（`_INPUT_RE` / `_OUTPUT_RE` / `_STATE_RE`），解析不出日期的文件、目录、`.tmp` / `.part` 临时文件一律跳过；只删早于 `今天 - RR_RETENTION_DAYS` 的文件，当天与未来不删；不递归、不删目录本身；`RR_RETENTION_DRY_RUN=true` 只打日志，`RR_REMOTE_RETENTION_ENABLED=false` 单独关掉远端 `prune_remote()`；清理异常只记日志，不影响主流程。

**② 硬时限（`services/analyzer.py` 的 `Deadline`）**：`Deadline(time.monotonic())` 按 `RR_MAX_FILE_PROCESS_SECONDS` 计时，主流程每批前后调用 `ensure()`；模型批量调用由 `asyncio.wait_for(..., timeout=剩余时间)` 包裹，超时转 `ProcessingDeadlineExceeded`；超时时进度文件与失败文件均保留，下一轮调度续跑。

**③ 模型失败判定契约（`infra/model_client.py`）**：`complete_checked` / `batch_checked` 返回 `ModelResult(ok, text, error)`；429 / 5xx / 超时 / 连接错误 / 空内容 / JSON 不合规统一按 `RR_MODEL_RETRY_BASE_SECONDS × 2^attempt` 退避（封顶 `RR_MODEL_RETRY_MAX_SECONDS`，叠加 `RR_MODEL_RETRY_JITTER_SECONDS` 抖动）；429 另按 `Retry-After` 或 `RR_MODEL_RETRY_429_BASE_SECONDS × 2^attempt` 退避、受 `RR_MODEL_MAX_429_RETRIES` 限制。`complete` / `batch` 返回空串兜底（见第 7 节第 7 条）。

**④ 失败补跑状态机（`services/analyzer.py` + `failure_queue.py` + `progress.py`）**：每条记录带 `row_no`，两阶段 `STAGE_REASON` / `STAGE_RETARGET` 任一阶段失败且重试耗尽后写入 `output/.state/FAILED_{YYYYMMDD}.jsonl`；成功行写入 `output/.state/WA0233_{YYYYMMDD}.ndjson` 进度文件。失败文件非空且未超时时，按 `RR_FAILURE_RETRY_INTERVAL_SECONDS` 起、每轮翻倍至 `RR_FAILURE_RETRY_MAX_INTERVAL_SECONDS` 封顶不断补跑；补跑只重跑失败项，按 `stage` 从失败那一步继续，成功即从失败文件移除；跨轮次读进度文件跳过已完成行。失败文件清空后按第 5 节「空输入」条所述的 `row_no` 排序原子物化明细；队列非空绝不回传。

**⑤ 动态预算与加固精度**：`services/token_budget.py` 的 `request_budget()` 算单次请求输入预算，`batch_budget()` 以 TPM 窗口有效额度为窗口；`pack_by_budget()` 顺序不变、惰性消费，单条超预算先按字符比例截断并告警、仍超则单独成桶，`max_items` 为条数硬上限。阶段一分批按 TPM 窗口预算攒批并单条按上下文预算截断提示词（不影响输出原文），阶段二分段建议按上下文预算拼段，分层归纳按上下文预算合并。SFTP 取数先落 `.part` 再 `os.replace`，并二次校验 `st_size > 0`；回传先传 `.tmp`、先 `remove` 远端旧文件再 `rename`，允许覆盖同日重跑产物。`Pipeline` 检查 `incomplete / failed_count` 抛 `IncompleteProcessing`；`PipelineResult.metrics` 的键为 `detail_rows` / `summary_files` / `analyzer_retry_rounds` / `analyzer_duration_seconds`；`--cleanup-only` 用 `Settings.validate(strict=False)`，不要求模型/数据库凭据。

新增配置（全部有默认值，完整列表见 `.env.example`）：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `RR_RETENTION_DAYS` / `RR_RETENTION_DRY_RUN` / `RR_REMOTE_RETENTION_ENABLED` | `30` / `false` / `true` | 保留天数、演练开关、远端清理开关 |
| `RR_MAX_FILE_PROCESS_SECONDS` | `3600` | 单个文件处理总时限（秒） |
| `RR_FAILURE_RETRY_INTERVAL_SECONDS` / `RR_FAILURE_RETRY_MAX_INTERVAL_SECONDS` | `20` / `120` | 失败补跑起始/封顶间隔 |
| `RR_DIALOGUE_CHUNK_SIZE` / `RR_SUMMARY_CHUNK_SIZE` / `RR_INDUCTION_BATCH_SIZE` | `0` / `0` / `0` | 0 = 纯按 token 预算；正数 = 条数硬上限（退回固定分块） |
| `RR_DYNAMIC_CHUNKING` / `RR_MAX_ITEMS_PER_CHUNK` | `true` / `0` | 动态分块总开关 / 全局条数上限 |
| `RR_MODEL_CONTEXT_WINDOW` / `RR_MODEL_MAX_OUTPUT_TOKENS` / `RR_MODEL_BUDGET_SAFETY_RATIO` | `32768` / `2048` / `0.9` | 上下文预算三要素 |
| `RR_MODEL_MAX_RETRIES` / `RR_MODEL_RETRY_BASE_SECONDS` / `RR_MODEL_RETRY_MAX_SECONDS` / `RR_MODEL_RETRY_JITTER_SECONDS` | `3` / `1` / `30` / `0.3` | 通用重试与退避 |

常用命令：

```bash
python -m reject_reason --cleanup-only                              # 只跑一次清理
RR_RETENTION_DRY_RUN=true python -m reject_reason --cleanup-only  # 先演练，不真删
python -m unittest discover -s tests -v                           # 全部离线
```

> 安全提醒（沿用原有提示）：仓库自带 `.env` 含内网地址与明文凭据且未加入 `.gitignore`。若仓库要公开或共享给外部，请先删除该文件、把 `.env` 加回忽略规则，并轮换其中密钥。
