# 86_reject_reason

> 中国移动客服外呼场景下「客户拒绝原因」每日自动分析与优化建议服务。
>
> 本 README 依据 `master` 分支源码包梳理生成（包体 HTTP 200、gzip 合法、解压后含 28 个普通文件）。原仓库未提供 README、描述与依赖清单；下文凡涉及源码未显式声明的内容（如第三方依赖、部署示例），均已标注推断来源。

## 1. 项目定位

这是一个**常驻运行的每日批处理服务**：每天固定时间从 SFTP 拉取当天的客服外呼对话明细，调用大模型逐条识别「客户为什么拒绝推销」，把自由文本结果归一到标准标签体系，脱敏后落明细文件；再按业务类型统计拒绝原因分布、生成产品/客群/目标三个环节的优化建议，写入汇总文本并入库 MySQL，最后把结果文件回传 SFTP。

一句话概括数据链路：

```
SFTP 当日对话文件 → 逐条拒绝原因识别 → 标签归一化 → 号码脱敏 → 明细 CSV
                                      → 按业务统计 + 分层归纳优化建议 → 汇总 TXT / MySQL → 回传 SFTP
```

## 2. 进程模型与调度

`main.py` 用 `asyncio` 同时跑两个协程，并用一个 `Event` 解耦「取数」与「处理」：

| 协程 / 回调 | 职责 |
| --- | --- |
| `sftp_get` | 定时调度器。每天 `UPDATE_HOUR`（默认 19:00）激活，确保当日输入文件在本地存在且非空；成功后 `set()` 事件并休眠到次日 19:00 |
| `handle_task` | 等待事件，触发一次 `ab_rejection_reason(file_inner_time_str)` 任务，并登记 `tasks` 集合防止被回收 |
| `sftp_put` | 作为任务完成回调执行，把明细 CSV 与当日全部汇总 TXT 回传远端 |

```mermaid
flowchart TD
    A[main.py 常驻启动] --> B[sftp_get: 每日 19:00 激活]
    B --> C{本地 avl_origin 已有当日输入且非空?}
    C -- 否 --> D[SFTP 拉取远端文件]
    D --> E{拉取成功?}
    E -- 否 --> F[等待 10 分钟重试] --> C
    E -- 是 --> G[set Event 唤醒 handle_task]
    C -- 是 --> G
    G --> H[ab_rejection_reason 异步任务]
    H --> I[阶段一: 逐条识别 → 标签重定位 → 脱敏 → WA0233*.csv]
    I --> J[阶段二: 按业务统计占比 + 分块优化建议 + 循环归纳 → WA0235*.txt]
    J --> K[写入 MySQL ABtext]
    K --> L[去掉明细 CSV 表头]
    L --> M[sftp_put: 回传 CSV 与当日全部 TXT]
```

取数细节：输入不存在或为空时通过 `paramiko` SFTP 拉取；远端 `stat` 失败或下载异常会打日志并进入 10 分钟重试循环，不会误触发下游任务（源码注释指出 `sftp.get` 失败时仍可能留下空文件，因此代码二次校验文件大小）。

## 3. 目录结构

```
.
├── config.py                     # 全局配置：调度时刻、文件前缀、目录、SFTP/MySQL/大模型连接
├── main.py                       # 进程入口：调度、SFTP 取数/回传、任务编排
├── tasks/
│   ├── AB_rejection_reason.py    # 核心业务：两阶段分析与结果落盘
│   └── retarget_labels.py        # 把模型返回的自由标签重定位到标准标签体系
├── prompts/
│   ├── __init__.py               # 提示词注册中心（单例 AllPromptsDict）
│   ├── AB_rejection_reason/      # 单条对话：拒绝原因识别（含 28 类 LABELS）
│   ├── AB_product_opt_part/      # 分块：产品/客群/目标环节优化建议
│   ├── AB_product_opt_sum/       # 汇总：多层归纳收敛为一份建议
│   ├── label_retarget/           # 标签重定位
│   └── AB_rejection_reason_bak/  # 历史备份变体，当前未注册、不参与运行
├── tools/
│   ├── model_conn.py             # OpenAI 兼容接口异步调用与并发封装
│   ├── utils.py                  # JSON 容错解析、动态导入、异步异常装饰器
│   ├── de_phone.py               # 电话号码脱敏
│   └── sql_conf.py               # MySQL 建表与结果写入
└── .idea/                        # IDE 工程配置，非业务代码
```

提示词采用**动态注册**机制：`prompts.AllPromptsDict` 是单例字典，各子包用 `abs_import` 按路径加载自己的 `prompt.py`，并把 `(系统提示词, 用户提示词模板, 附加信息访问器)` 三元组注册进去；业务侧统一通过 `all_prompts_dict[名称][0/1/2]` 调用。`prompts/__init__.py` 只导入 4 个启用包，`AB_rejection_reason_bak` 虽存在但未被导入，属于历史版本（其输出多一个 `optimization_recommendation` 字段）。

## 4. 数据契约

### 4.1 输入

| 项 | 说明 |
| --- | --- |
| 文件名 | `F09174{YYYYMMDD000000}.csv`，例如 `F0917420261201000000.csv` |
| 本地目录 | `avl_origin/`（启动时自动创建） |
| 远端目录 | `/ftpdata2/data_reverse/wangsi/app_file` |
| 格式 | 制表符 `\t` 分隔、**无表头**、`header=None` 读取 |
| 列定义 | 第 1 列电话号；第 2 列用户（客户）对话文本；第 3 列客服对话文本；第 4 列业务类型 |

> 扩展名是 `.csv`，实际是 TSV；代码按 `chunksize=12` 分块读取。

### 4.2 输出

| 文件 / 表 | 说明 |
| --- | --- |
| `output/WA0233{YYYYMMDD000000}.csv` | 明细结果，`\t` 分隔。列：`用户对话 / 客服对话 / 分析过程 / 拒绝原因 / 业务类型`。先写表头，任务收尾时用 `skiprows=1` 重写为**无表头**文件，下游按位置解析 |
| `output/WA0235{YYYYMMDDHHmmss}.txt` | 单业务汇总。正文 = 各拒绝原因占比 + 分隔线 + 归纳后的优化建议；最后在文件开头补 `日期\t业务类型\t` |
| `output/MIDDLE_{YYYYMMDDHHmmss}.ndjson` | 中间产物，每行一条 `{"ai_result": "..."}`，作为分层归纳的输入 |
| MySQL 表 `ABtext` | 字段 `id / date / type / number / text`，自动 `CREATE TABLE IF NOT EXISTS`；`date` 为 8 位日期字符串，`type` 为业务类型，`number` 为该业务条数，`text` 为汇总正文 |
| 回传目录 | `/bassgpfs2/data_reverse/wangsi`；`sftp_put` 上传明细 CSV，以及本地 `output/` 下所有匹配 `WA0235` + 当天日期前缀的 `.txt` |

TXT 文件名中的 `HHmmss` 来自**生成时刻**，`sftp_put` 按 `WA0235{YYYYMMDD}` 前缀匹配上传，因此同一天产生的多个汇总文件都会被回传。

## 5. 核心业务逻辑

### 阶段一：单条对话拒绝原因识别

1. 每个 12 行分块前 `await asyncio.sleep(30)` 限流。
2. 把「客服推销对话」+「客户应答对话」注入 `AB_rejection_reason` 提示词，要求模型以中国移动资深客服视角，从 28 类标签中选取原因，并严格返回 `{"reject_reason", "analytical_process"}`。
3. `json_output_format` 做容错解析：剥离 `<think>…</think>` → 优先提取 ` ```json ` 代码块、其次首个 `{...}` → 最多 3 轮修复（中文引号/冒号替换、清理值内多余引号）。解析失败统一兜底为 `{"reject_reason": "短秒挂机", "analytical_process": ""}`。
4. `retarget_labels` 再调一次模型：把上一步的自由标签映射到 `LABELS` 中语义最接近的序号（返回 `label_idx`）；越界或异常则保留原标签，因此个别结果可能不在标准标签集内。
5. `de_phone` 对客服/客户对话做号码脱敏（数字与中文数字混合形态按启发式规则打 `*`），再追加写入明细 CSV。

模型侧统一由 `tools/model_conn.py` 以 OpenAI 兼容 `/v1/chat/completions` 接口调用，`temperature=0`，`aiohttp` 异步并发；超时或返回异常时返回空字符串，由上层兜底。`async_process_queries` 用 `asyncio.gather` 批量并发，业务侧并发上限 `MAX_TN = 8`。

### 阶段二：按业务类型统计与优化建议

1. 业务类型取自输入第 4 列的集合，与白名单 `{"模组升档", "宽带新装", "修复", "宽带提速", "FTTR"}` 取交集；若完全没收集到业务类型，则用全量白名单兜底。
2. 逐业务从明细 CSV 筛选数据，计算 `拒绝原因` 占比（`value_counts / 总条数`，格式化为两位百分数）写入 TXT。
3. 每 100 条拼成 `序号. 拒绝原因: 分析过程` 的文本，调用 `AB_product_opt_part`，要求从**产品设计、客群迭代、目标迭代**三个环节分析推销失败原因并给建议；每批 `sleep(30)`，结果逐行写入 NDJSON。
4. `cyc_induction` 分层归纳：每次读取最多 10 条建议合并成一批，调用 `AB_product_opt_sum` 汇总成更全面的建议，把结果重新放回队列，循环直到队列收敛为 1 条，将最终建议追加到 TXT。
5. TXT 加上 `日期\t业务类型\t` 前缀后重写，并调用 `save_result` 写入 MySQL `ABtext`。
6. 全部业务处理完，去掉明细 CSV 的表头行。

## 6. 标准拒绝原因标签（28 类）

以下保持源码 `prompts/AB_rejection_reason/prompt.py` 原文（含个别疑似笔误，如「老人再用」）：

| # | 标签 | # | 标签 |
| --- | --- | --- | --- |
| 1 | 短秒挂机 | 15 | 表示去线下营业厅咨询 |
| 2 | 表示流量够用 | 16 | 表示不信任 |
| 3 | 表示价格太贵不划算/不合适 | 17 | 表示听不懂 |
| 4 | 表示号码/流量很少使用 | 18 | 表示对宽带/网速不满 |
| 5 | 表示还想要用以前业务/当前业务 | 19 | 表示偏好不限量 |
| 6 | 表示客户存在多个号卡 | 20 | 表示已经改了套餐/业务 |
| 7 | 表示改套餐/取消业务意向 | 21 | 表示非机主再用/单位卡 |
| 8 | 表示再考虑一下或有需要(以后/到期)再说 | 22 | 表示该卡是校园卡或客户为校园客户 |
| 9 | 表示对来电反感不耐烦 | 23 | 表示在外地 |
| 10 | 表示家里单位有网/疑似有网 | 24 | 表示当前已有副卡 |
| 11 | 表示手机/宽带老人再用 | 25 | 表示只考虑多一些通话时长 |
| 12 | 表示听不清 | 26 | 表示不需要副卡 |
| 13 | 表示当前有事情在忙 | 27 | 表示不需要定向流量/偏好通用流量/副卡流量 |
| 14 | 表示存在转网/换卡销号倾向 | 28 | 表示新换机 |

`短秒挂机` 是兜底标签：客户未表达明确拒绝理由、只想尽快结束通话，或模型结果难以归类时使用。

## 7. 配置与运行

### 配置项（`config.py`）

| 配置 | 用途 |
| --- | --- |
| `UPDATE_HOUR = 19` | 每日触发时刻 |
| `INPUT_PREFIX` / `OUTPUT_PREFIX_CSV` / `OUTPUT_PREFIX_TXT` | 输入与输出文件名前缀 |
| `LOCAL_INPUT_DIR` / `LOCAL_OUTPUT_DIR` | 本地输入、输出目录 |
| `REMOTE_INPUT_DIR` / `REMOTE_OUTPUT_DIR` | SFTP 取数、回传目录 |
| `sftp_config` / `mysql_config` | SFTP 与 MySQL 连接信息 |
| `MODEL_NAME` / `BASE_URL` / `MODEL_KEY` | 大模型名称、OpenAI 兼容地址与密钥 |

> 源码中连接地址与凭据为硬编码，**本文档不复述明文**。上线前建议迁移到环境变量或配置中心；`model_conn.py` 使用 `verify_ssl=False`，内网自签场景之外同样需要评估。`config.py` 注释里还保留了其他模型/地址备选与两条 `docker run` / `mysql:8.0` 容器示例，属于部署参考而非可执行脚本。

### 依赖

仓库未提供 `requirements.txt`。按源码 `import` 推断，运行需要：`paramiko`、`pandas`、`aiohttp`、`pymysql`，以及标准库 `asyncio`、`json`、`re` 等；模型服务需兼容 OpenAI Chat Completions 协议。

### 运行

```bash
# 启动常驻服务；main.py 会自动创建 avl_origin/ 与 output/
python main.py
```

单独跑一次分析任务（需先备好对应输入文件）：

```bash
python -c "import asyncio; from tasks.AB_rejection_reason import ab_rejection_reason; asyncio.run(ab_rejection_reason('20261201000000'))"
```

> `tasks/AB_rejection_reason.py` 的 `__main__` 里写死了调试日期 `20251009000000`，直接 `python tasks/AB_rejection_reason.py` 只会处理该日期的文件。

## 8. 已知注意点

- **单日单次触发**：19:00 前休眠，成功后直接休眠到次日 19:00；当天重复到达的文件不会触发第二次处理。
- **限流较重**：分块读取、分块建议、归纳轮次前均有 `asyncio.sleep(30)`，大批量数据整体耗时较长。
- **空业务分支风险**：某业务当天筛选结果为 0 条时不会生成中间 NDJSON，而 `cyc_induction` 仍会尝试读取该文件并抛错；异常被 `async_error_handler` 捕获后仅打印日志、任务返回 `None`，当日后续业务与入库可能中断，但 `sftp_put` 回调仍会执行。
- **模型返回不可靠时**：空字符串会被解析为兜底标签/原标签；`cyc_induction` 中模型调用异常时默认写入单条空结果，可能使该业务的最终优化建议为空。
- **脱敏是启发式规则**：`de_phone` 按号码形态匹配数字（含中文数字）后打码，不保证覆盖所有变体，也不处理其他个人信息。
- **输出格式约定**：明细 CSV 最终无表头；TXT 内容以 `日期\t业务类型\t` 开头且与正文同一行，下游系统需按此约定解析。
- **备份提示词未启用**：`AB_rejection_reason_bak` 未注册进 `all_prompts_dict`，修改它不会影响线上行为。
- **同步回传**：`sftp_put` 在任务完成回调里同步执行，会短暂阻塞事件循环。
