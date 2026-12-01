# 86_reject_reason（重构版）

> 中国移动客服外呼场景下「客户拒绝原因」每日自动分析与优化建议服务。
>
> 本版本对原仓库做**等价重构**：对外数据契约（文件名、分隔符、列顺序、MySQL 表结构、每日 19:00 触发）保持不变，内部按职责重新分层，去掉 `sys.path` 注入、动态提示词注册、全局可变状态与散落的 `print`。

## 1. 架构分层

```
配置/契约   settings.py · models.py
    ↓
提示词     prompts/        四个显式导出的 Prompt 值对象 + 28 类标准标签
    ↓
基础设施   infra/          ModelClient（大模型）· SftpGateway（取数/回传）· ResultRepository（入库）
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
├── .env                                 # 运行配置（原 config.py 的真实值，启动自动加载）
├── .env.example                         # 全部可覆盖项的占位模板
├── README.md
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
│   │   ├── sftp_client.py
│   │   └── mysql_repository.py
│   ├── services/                        # 业务编排
│   │   ├── analyzer.py
│   │   ├── summarizer.py
│   │   └── pipeline.py
│   ├── scheduler.py                     # 每日调度
│   └── utils/text.py                    # JSON 容错解析 / 脱敏 / 分块
└── tests/test_refactor.py               # 离线单元测试
```

原 `.idea/`（IDE 配置）与 `prompts/AB_rejection_reason_bak/`（未注册的历史提示词）已从代码树移除。`.env` 按需求随项目提供并参与版本管理，因此 `.gitignore` 不再忽略它。

## 3. 快速开始

```bash
pip install -r requirements.txt          # 或 pip install -e .
python -m reject_reason                  # 常驻服务，每日 19:00 触发，自动读项目根 .env
python -m reject_reason --once 20261201000000   # 立即跑一次（输入需已在 avl_origin/）
python -m reject_reason --log-level DEBUG
python -m reject_reason --env-file /path/to/other.env   # 指定其他配置文件
python -m reject_reason --no-env-file                   # 只用进程环境变量
```

`.env` 已按原 `config.py` 的值填好，解压即可运行，无需先复制模板。加载规则：**进程里已存在的同名环境变量优先**，临时覆盖不用改文件，例如 `RR_UPDATE_HOUR=21 python -m reject_reason`。加载由 `dotenv.py` 用标准库完成，不新增依赖；日志只打印加载了几个键，不打印任何值。缺项时仍会报错退出（退出码 2），不会带着空配置静默运行。

## 4. 配置

所有可变项通过 `RR_*` 环境变量注入，启动时由 `apply_env_file()` 从项目根 `.env` 补齐，`Settings.from_env()` 统一构造；路径、前缀、分块大小、限流时长全部是 `Settings` 的字段，测试可直接构造自定义实例。

| 分组 | 变量 | 默认值 |
| --- | --- | --- |
| 调度 | `RR_UPDATE_HOUR` / `RR_RETRY_INTERVAL_SECONDS` | `19` / `600` |
| 限流 | `RR_RATE_LIMIT_SECONDS` / `RR_MAX_CONCURRENCY` | `30` / `8` |
| 分块 | `RR_DIALOGUE_CHUNK_SIZE` / `RR_SUMMARY_CHUNK_SIZE` / `RR_INDUCTION_BATCH_SIZE` | `12` / `100` / `10` |
| SFTP | `RR_SFTP_HOST/PORT/USER/PASSWORD`、`RR_REMOTE_INPUT_DIR`、`RR_REMOTE_OUTPUT_DIR` | 无默认（必填） |
| MySQL | `RR_MYSQL_HOST/PORT/USER/PASSWORD/DB` | 库默认 `reject_reason` |
| 大模型 | `RR_MODEL_NAME/BASE_URL/KEY/TIMEOUT_SECONDS/VERIFY_SSL` | 超时 120s，默认不校验 SSL |

> **配置来源**：`.env` 的值逐项迁移自原仓库 `config.py`（SFTP / MySQL / 模型地址与密钥、19:00 触发、12/100/10 分块、8 并发、30 秒限流），行为与原实现一致；源码里不再保留任何硬编码凭据。`.env.example` 是同名占位模板，换环境时复制覆盖即可。`RR_MODEL_VERIFY_SSL=true` 可启用证书校验（内网自签场景默认关闭）。
>
> **注意**：`.env` 内含内网地址与明文凭据，且未加入 `.gitignore`。若仓库日后要公开或共享给外部，请先删掉该文件、把 `.env` 加回忽略规则，并轮换其中密钥。

## 5. 数据契约（保持不变）

**输入**：`avl_origin/F09174{YYYYMMDD000000}.csv`，制表符分隔、无表头、4 列（电话号 / 用户对话 / 客服对话 / 业务类型）；远端目录 `/ftpdata2/data_reverse/wangsi/app_file`。

**输出**：

| 产物 | 约定 |
| --- | --- |
| `output/WA0233{YYYYMMDD000000}.csv` | 明细，制表符分隔、**无表头**，列顺序：用户对话 / 客服对话 / 分析过程 / 拒绝原因 / 业务类型 |
| `output/WA0235{YYYYMMDDHHmmss}.txt` | 单业务汇总，正文 = 各拒绝原因占比 + 分隔线 + 归纳后的优化建议；文件以 `日期\t业务类型\t` 开头 |
| `output/MIDDLE_{YYYYMMDDHHmmss}.ndjson` | 中间产物，每行 `{"ai_result": "..."}` |
| MySQL `ABtext` | `id / date / type / number / text`，自动建表 |
| 回传 | `/bassgpfs2/data_reverse/wangsi`，上传明细 CSV + 当日全部 `WA0235{YYYYMMDD}*.txt` |

业务白名单：`模组升档 / 宽带新装 / 修复 / 宽带提速 / FTTR`。28 类标准标签原文保留在 `prompts/rejection_reason.py`。

## 6. 重构对照

| 原实现 | 重构后 |
| --- | --- |
| 4 处 `sys.path.append` 保证模块可导入 | 标准包结构 + `python -m reject_reason`，零路径注入 |
| `AllPromptsDict` 单例 + `abs_import` 按文件路径动态注册 + `[0]/[1]/[2]` 魔法下标 | 显式导出的 `Prompt` 值对象，`render()` 带命名参数，IDE 可跳转、可类型检查 |
| 5 个提示词子包各复制一份注册样板 | 4 个纯数据模块，共用一个 18 行的 `Prompt` 定义 |
| `file_inner_time_str` / `tasks` 模块级全局变量 | 日期显式传参，`DailyScheduler` 持有运行状态，无跨协程隐式共享 |
| 调度靠 `Event` + `add_done_callback` + 全局 `set` | `Pipeline.run()` 线性编排；回调式回传改为流程最后一步 |
| 满屏 `print`、模型返回直接打屏 | 统一 `logging`，模型原文仅 DEBUG 输出 |
| `async_error_handler` 吞掉异常返回 `None`，回传回调照常执行 | 异常向上抛出，调度层显式记录失败且不回传 |
| 同步 `paramiko` / `pymysql` 阻塞事件循环 | `asyncio.to_thread` 包裹 |
| 每次请求新建 `ClientSession` | 会话与连接池复用，超时/状态码统一处理 |
| 明细 CSV 先写表头、收尾再 `skiprows=1` 重写 | 直接生成无表头文件，少一次全量读写 |
| 阶段一/二混在 250 行函数里，分块逻辑重复两遍 | `DialogueAnalyzer` / `BusinessSummarizer` 各司其职，公共分块用 `chunked()` |
| 无依赖清单、无 `.gitignore`、`.idea/` 入库 | `requirements.txt` / `pyproject.toml` / `.gitignore` / `.env.example` 齐备 |

## 7. 顺手修掉的边界问题

1. **JSON 代码块解析失效**：原 `load_json` 在成功提取 ` ```json ` 块后，被后续 `else: json_content = ""` 清空；重写为按候选优先级依次尝试。
2. **第三轮修复破坏 JSON 结构**：原正则替换会丢掉 `键:` 与外层引号，现保留 `"键": "值"` 结构。
3. **标签序号越界**：`label_idx=0` 原本会被 `LABELS[-1]` 取到最后一个标签，现校验 `1 <= idx <= 28`。
4. **空业务分支崩溃**：某业务当天 0 条时，原代码仍读取不存在的 NDJSON；现写「（当日无数据）」并跳过建议归纳，其余业务照常处理。
5. **单业务入库失败中断全量**：现在单条入库异常记录日志后继续，其余业务不受影响。
6. **异常被吞后照常回传**：改为只有完整成功才回传，失败留在下一轮调度或人工介入。

> 仍保留的原有行为：输入为空/缺失时每 10 分钟重试取数；当天成功后直接休眠到次日 19:00；业务类型与白名单取交集（交集为空时不生成汇总）；每块前的 30 秒限流。

## 8. 测试

```bash
python -m unittest discover -s tests -v
```

测试覆盖 JSON 容错解析、脱敏、提示词渲染、路径契约、调度时刻计算，以及用假模型客户端跑通的阶段一流程和「空业务不崩」的阶段二分支，**不连接任何外部服务**。
