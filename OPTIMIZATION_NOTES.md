# 86_reject_reason 优化说明（v0.3）

> 目标链路不变：SFTP 捞取当日 F0917 → `DialogueAnalyzer` 逐条识别 →
> `BusinessSummarizer` 按业务汇总 → 生成 WA0233 明细 / WA0235 汇总 → MySQL 入库 → 回传 SFTP。
> 下面所有改动都在这条链路上做增强，输入输出契约（6 列 TSV / 8 列无表头明细 / WA0235 三段格式）保持逐字兼容。

## 1. 取数与产物定时清理（默认保留 30 天）

新增 `reject_reason/infra/retention.py`，`RetentionPolicy` 在常驻启动、每日任务结束（无论成功失败）、`--once` 结束、`--cleanup-only` 时各执行一次。

| 区域 | 清理对象 |
| --- | --- |
| `avl_origin/` | `F09174{YYYYMMDDHHMMSS}.csv` |
| `output/` | `WA0233*.csv` / `WA0235*.txt` / `MIDDLE_*.ndjson` |
| `output/.state/` | `FAILED_*.jsonl` / `WA0233_*.ndjson`（续跑状态） |
| SFTP 输入目录 | 同上 F0917 命名契约的文件 |
| SFTP 回传目录 | 同上 WA0233 / WA0235 命名契约的文件 |

安全边界（避免误删生产文件）：

- 日期**只从文件名解析**，解析不出日期的文件、目录、`.tmp` / `.part` 临时文件一律跳过；
- 当天与未来的文件不删，只删早于 `今天 - retention_days` 的；
- 不递归、不删远端目录本身；
- `RR_RETENTION_DRY_RUN=true` 只打日志不删；`RR_REMOTE_RETENTION_ENABLED=false` 可单独关掉远端清理；
- 清理异常只记日志，不影响主流程。

## 2. 单个文件最大处理时间

`RR_MAX_FILE_PROCESS_SECONDS`（默认 3600s）是**整个 DialogueAnalyzer 环节的硬时限**，覆盖首次处理 + 所有失败补跑：

- `Deadline` 用 `time.monotonic()` 计时，每批前后检查；
- 连模型调用本身也用 `asyncio.wait_for(..., timeout=剩余时间)` 包裹，单次调用卡死不会拖过时限；
- 超时抛 `ProcessingDeadlineExceeded`，`Pipeline` 不进入阶段二、不回传；
- 已成功的行进度文件、失败项留失败文件，下一轮调度自动续跑。

## 3. 模型失败重试 + 失败文件补跑

**模型层**（`infra/model_client.py`）：把 429 专属重试扩成统一重试——429 / 5xx / 超时 / 连接错误 / 空内容 / JSON 不合规都走指数退避 + 抖动；新增 `complete_checked` / `batch_checked` 返回 `ModelResult(ok, text, error)`，业务层能精确知道哪一条失败；旧 `complete` / `batch` 签名与「失败返回空串兜底」语义保留。

**业务层**（`services/analyzer.py` + `failure_queue.py` + `progress.py`）：

1. 每条记录带 `row_no`，两阶段（拒绝原因识别、标签重定位）任一阶段失败，重试耗尽后写入 `output/.state/FAILED_{YYYYMMDD}.jsonl`；
2. 成功的行写入 `output/.state/WA0233_{YYYYMMDD}.ndjson` 进度文件；
3. 只要失败文件非空且未超时，按 `RR_FAILURE_RETRY_INTERVAL_SECONDS` 起、翻倍到 `RR_FAILURE_RETRY_MAX_INTERVAL_SECONDS` 封顶，不断补跑，直到**文件清空**或**超过最大处理时间**；
4. 补跑只重跑失败项（含 `stage` 记录：从失败的那一步继续，不重复已成功阶段），成功即从失败文件移除；
5. 跨轮次续跑：下一轮读进度文件跳过已完成行，只处理失败行，不重复调模型；
6. 失败文件清空后，按 `row_no` 排序一次性物化 WA0233（先写 `.tmp` 再 `os.replace`），保证与输入逐行对应、无表头、无半成品；队列非空绝不回传。

## 4. 动态分段汇总（不再固定 100 条）

新增 `services/token_budget.py`：

```
可用输入预算 = (context_window - max_output_tokens - system - 模板) × 安全系数
             再与 TPM 窗口有效额度取小，扣掉输出预留
```

按**每条实际渲染长度**贪心装桶，短文本多装、长文本少装，尽量用满上下文、减少分段与归纳轮次。三处全部动态化：

| 环节 | 旧策略 | 新策略 |
| --- | --- | --- |
| 阶段一分批 | 固定 12 条 | 按 TPM 窗口 token 预算攒批；单条按上下文预算截断提示词（不影响输出原文） |
| 阶段二分段建议 | 固定 100 条 | 按上下文预算拼段 |
| 阶段二分层归纳 | 固定 10 条 | 按上下文预算合并 |

`RR_DIALOGUE_CHUNK_SIZE` / `RR_SUMMARY_CHUNK_SIZE` / `RR_INDUCTION_BATCH_SIZE` 保留为**条数硬上限**，默认改成 `0`（不限）；想退回固定条数，填正数即可。`RR_DYNAMIC_CHUNKING=false` 可整体退回旧行为。`PRODUCT_OPT_PART_PROMPT` 里写死的「已知 100 条」也改成动态表述。

## 5. 顺手做的其他加固

- **原子 IO**：SFTP 取数先落 `.part` 再替换，回传先传 `.tmp` 再 `rename`，下游不会读到半文件；同日重跑可覆盖旧产物。
- **失败不回传**：`Pipeline` 双保险检查 `incomplete / failed_count`，不完整直接抛 `IncompleteProcessing`。
- **运行指标**：`PipelineResult.metrics` 带明细行数、汇总份数、补跑轮数、阶段一耗时。
- **配置校验**：新增参数全部纳入 `Settings.validate()`；`--cleanup-only` 用 `strict=False`，不需要模型/数据库凭据也能清理。
- **CLI**：新增 `--cleanup-only`；`RR_RETENTION_DRY_RUN=true python -m reject_reason --cleanup-only` 可先演练再上线。

## 6. 新增/修改文件

| 文件 | 变化 |
| --- | --- |
| `services/token_budget.py` | 新增：动态预算与贪心装桶 |
| `services/failure_queue.py` | 新增：失败文件 JSONL 队列 |
| `services/progress.py` | 新增：逐行进度文件 |
| `infra/retention.py` | 新增：本地 + 远端保留期清理 |
| `infra/model_client.py` | 重写：统一重试 + `*_checked` 接口 |
| `infra/sftp_client.py` | 重写：原子取数/回传 + `prune_remote` |
| `services/analyzer.py` | 重写：时限、重试、补跑、续跑、按序落盘 |
| `services/summarizer.py` | 重写：动态分段与归纳 |
| `services/pipeline.py` / `scheduler.py` / `__main__.py` | 不完整不回传、定时清理、CLI |
| `settings.py` / `models.py` / `.env.example` / `README.md` | 配置与契约扩展 |
| `tests/test_optimizations.py` | 新增：预算分桶、失败队列、重试补跑、超时、续跑、清理、模型重试、动态分段 |

## 7. 验证

```bash
python -m unittest discover -s tests -v     # 原有 47 项 + 新增优化项，全部离线通过
python -m reject_reason --cleanup-only      # 只跑清理
RR_RETENTION_DRY_RUN=true python -m reject_reason --cleanup-only   # 演练清理
```

> 提醒：仓库自带的 `.env` 含内网地址与明文凭据且未加入 `.gitignore`。若仓库要公开或共享给外部，请先删除该文件、把 `.env` 加回忽略规则，并轮换其中密钥。
