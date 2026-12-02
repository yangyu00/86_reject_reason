"""集中配置：运行参数、文件路径工厂与外部连接信息。

所有凭据只从环境变量读取，源码中不保留任何明文。
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar, Mapping

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# 上游标准 F0917（io_samples/F0917420261201000000.csv）：\t 分隔的 6 列无表头 TSV，
# 业务类型为外呼策略口径；历史业务类型口径仍保留在白名单中，
# 汇总阶段按「当日收集类型 ∩ 白名单」取交集。
DEFAULT_BUSINESS_TYPES = frozenset(
    {
        "升档融权益", "流量包", "中高端风险修复", "套餐升档",
        "模组升档", "宽带新装", "修复", "宽带提速", "FTTR",
    }
)


class ConfigurationError(RuntimeError):
    """必需配置缺失或非法。"""


@dataclass(frozen=True)
class SftpSettings:
    host: str = ""
    port: int = 22
    username: str = ""
    password: str = ""


@dataclass(frozen=True)
class MysqlSettings:
    host: str = ""
    port: int = 3306
    user: str = ""
    password: str = ""
    database: str = "reject_reason"
    charset: str = "utf8mb4"


@dataclass(frozen=True)
class ModelSettings:
    name: str = ""
    base_url: str = ""
    api_key: str = ""
    temperature: float = 0.0
    timeout_seconds: float = 120.0
    verify_ssl: bool = False

    # TPM 自适应限流：按用量预约，不再按块固定等待
    tpm_limit: int = 100_000                    # 服务端额度：10 万 tokens/分钟
    tpm_window_seconds: float = 60.0           # 滑动窗口长度
    tpm_safety_ratio: float = 0.9              # 有效额度 = tpm_limit × ratio
    tokens_per_char: float = 1.0               # 输入粗估：字符 → token
    reserve_output_tokens: int = 1024          # 单次输出预留
    max_429_retries: int = 3                   # 429 最大重试次数
    retry_429_base_seconds: float = 2.0        # 429 指数退避基数

    # 上下文动态分块
    context_window: int = 32768                # 模型上下文窗口
    max_output_tokens: int = 2048              # 单次生成上限
    budget_safety_ratio: float = 0.9           # 预算安全系数

    # 通用重试（网络抖动 / 5xx / 空返回 / JSON 不合规）
    max_retries: int = 3
    retry_base_seconds: float = 1.0
    retry_max_seconds: float = 30.0
    retry_jitter_seconds: float = 0.3


@dataclass(frozen=True)
class Settings:
    # 调度与分块（TPM 限流参数集中在 ModelSettings）
    update_hour: int = 19
    retry_interval_seconds: float = 600.0
    # 0 = 不按条数硬限，完全交给 token 预算；>0 作为兼容旧配置的硬上限
    dialogue_chunk_size: int = 0
    summary_chunk_size: int = 0
    induction_batch_size: int = 0
    max_items_per_chunk: int = 0
    dynamic_chunking: bool = True
    max_concurrency: int = 8
    allowed_business_types: frozenset = DEFAULT_BUSINESS_TYPES

    # 单文件最大处理时间 / 失败补跑
    max_file_process_seconds: float = 3600.0
    failure_retry_interval_seconds: float = 20.0
    failure_retry_max_interval_seconds: float = 120.0

    # 保留期清理
    retention_days: int = 30
    retention_dry_run: bool = False
    remote_retention_enabled: bool = True

    # 文件命名契约（下游按位置解析，勿随意修改）
    input_prefix: str = "F09174"
    output_csv_prefix: str = "WA0233"
    output_txt_prefix: str = "WA0235"
    # 上游标准 F0917：文件名后缀为 .csv，内容仍是制表符分隔的无表头 TSV，
    # 不是逗号分隔的 CSV，勿因后缀误判分隔符
    input_suffix: str = "csv"

    local_input_dir: Path = PROJECT_ROOT / "avl_origin"
    local_output_dir: Path = PROJECT_ROOT / "output"
    remote_input_dir: str = "/ftpdata2/data_reverse/wangsi/app_file"
    remote_output_dir: str = "/bassgpfs2/data_reverse/wangsi"

    sftp: SftpSettings = field(default_factory=SftpSettings)
    mysql: MysqlSettings = field(default_factory=MysqlSettings)
    model: ModelSettings = field(default_factory=ModelSettings)

    # ---- 路径工厂 ----
    @staticmethod
    def date_prefix(date_str: str) -> str:
        """14 位时间戳 → 8 位日期，如 20261201000000 → 20261201。"""
        return date_str[:8]

    @property
    def state_dir(self) -> Path:
        """续跑状态目录跟随 output，便于测试用临时目录整体隔离。"""
        return self.local_output_dir / ".state"

    def input_filename(self, date_str: str) -> str:
        return f"{self.input_prefix}{date_str}.{self.input_suffix}"

    def input_path(self, date_str: str) -> Path:
        return self.local_input_dir / self.input_filename(date_str)

    def remote_input_path(self, date_str: str) -> str:
        return f"{self.remote_input_dir.rstrip('/')}/{self.input_filename(date_str)}"

    def csv_filename(self, date_str: str) -> str:
        return f"{self.output_csv_prefix}{date_str}.csv"

    def csv_path(self, date_str: str) -> Path:
        return self.local_output_dir / self.csv_filename(date_str)

    def remote_csv_path(self, date_str: str) -> str:
        return f"{self.remote_output_dir.rstrip('/')}/{self.csv_filename(date_str)}"

    def txt_filename(self, date_str: str, stamp: str) -> str:
        return f"{self.output_txt_prefix}{self.date_prefix(date_str)}{stamp}.txt"

    def txt_path(self, date_str: str, stamp: str) -> Path:
        return self.local_output_dir / self.txt_filename(date_str, stamp)

    def ndjson_path(self, date_str: str, stamp: str) -> Path:
        return self.local_output_dir / f"MIDDLE_{self.date_prefix(date_str)}{stamp}.ndjson"

    def failure_path(self, date_str: str) -> Path:
        return self.state_dir / f"FAILED_{self.date_prefix(date_str)}.jsonl"

    def progress_path(self, date_str: str) -> Path:
        return self.state_dir / f"WA0233_{self.date_prefix(date_str)}.ndjson"

    def ensure_directories(self) -> None:
        self.local_input_dir.mkdir(parents=True, exist_ok=True)
        self.local_output_dir.mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)

    def max_items(self, legacy_size: int) -> int:
        """旧分块尺寸与全局上限取较小正数；都为 0 表示不按条数硬限。"""
        candidates = [value for value in (legacy_size, self.max_items_per_chunk) if value and value > 0]
        return min(candidates) if candidates else 0

    # ---- 构造与校验 ----
    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        e = env if env is not None else os.environ

        def text(key: str, default: str = "") -> str:
            return e.get(key, default)

        def integer(key: str, default: int) -> int:
            raw = e.get(key)
            return int(raw) if raw not in (None, "") else default

        def decimal(key: str, default: float) -> float:
            raw = e.get(key)
            return float(raw) if raw not in (None, "") else default

        def boolean(key: str, default: bool) -> bool:
            raw = e.get(key)
            if raw in (None, ""):
                return default
            return raw.strip().lower() in {"1", "true", "yes", "on"}

        return cls(
            update_hour=integer("RR_UPDATE_HOUR", 19),
            retry_interval_seconds=decimal("RR_RETRY_INTERVAL_SECONDS", 600.0),
            dialogue_chunk_size=integer("RR_DIALOGUE_CHUNK_SIZE", 0),
            summary_chunk_size=integer("RR_SUMMARY_CHUNK_SIZE", 0),
            induction_batch_size=integer("RR_INDUCTION_BATCH_SIZE", 0),
            max_items_per_chunk=integer("RR_MAX_ITEMS_PER_CHUNK", 0),
            dynamic_chunking=boolean("RR_DYNAMIC_CHUNKING", True),
            max_concurrency=integer("RR_MAX_CONCURRENCY", 8),
            max_file_process_seconds=decimal("RR_MAX_FILE_PROCESS_SECONDS", 3600.0),
            failure_retry_interval_seconds=decimal("RR_FAILURE_RETRY_INTERVAL_SECONDS", 20.0),
            failure_retry_max_interval_seconds=decimal("RR_FAILURE_RETRY_MAX_INTERVAL_SECONDS", 120.0),
            retention_days=integer("RR_RETENTION_DAYS", 30),
            retention_dry_run=boolean("RR_RETENTION_DRY_RUN", False),
            remote_retention_enabled=boolean("RR_REMOTE_RETENTION_ENABLED", True),
            remote_input_dir=text("RR_REMOTE_INPUT_DIR", "/ftpdata2/data_reverse/wangsi/app_file"),
            remote_output_dir=text("RR_REMOTE_OUTPUT_DIR", "/bassgpfs2/data_reverse/wangsi"),
            sftp=SftpSettings(
                host=text("RR_SFTP_HOST"),
                port=integer("RR_SFTP_PORT", 22),
                username=text("RR_SFTP_USER"),
                password=text("RR_SFTP_PASSWORD"),
            ),
            mysql=MysqlSettings(
                host=text("RR_MYSQL_HOST"),
                port=integer("RR_MYSQL_PORT", 3306),
                user=text("RR_MYSQL_USER"),
                password=text("RR_MYSQL_PASSWORD"),
                database=text("RR_MYSQL_DB", "reject_reason"),
            ),
            model=ModelSettings(
                name=text("RR_MODEL_NAME"),
                base_url=text("RR_MODEL_BASE_URL"),
                api_key=text("RR_MODEL_KEY"),
                timeout_seconds=decimal("RR_MODEL_TIMEOUT_SECONDS", 120.0),
                verify_ssl=boolean("RR_MODEL_VERIFY_SSL", False),
                tpm_limit=integer("RR_MODEL_TPM_LIMIT", 100_000),
                tpm_window_seconds=decimal("RR_MODEL_TPM_WINDOW_SECONDS", 60.0),
                tpm_safety_ratio=decimal("RR_MODEL_TPM_SAFETY_RATIO", 0.9),
                tokens_per_char=decimal("RR_MODEL_TOKENS_PER_CHAR", 1.0),
                reserve_output_tokens=integer("RR_MODEL_RESERVE_OUTPUT_TOKENS", 1024),
                max_429_retries=integer("RR_MODEL_MAX_429_RETRIES", 3),
                retry_429_base_seconds=decimal("RR_MODEL_RETRY_429_BASE_SECONDS", 2.0),
                context_window=integer("RR_MODEL_CONTEXT_WINDOW", 32768),
                max_output_tokens=integer("RR_MODEL_MAX_OUTPUT_TOKENS", 2048),
                budget_safety_ratio=decimal("RR_MODEL_BUDGET_SAFETY_RATIO", 0.9),
                max_retries=integer("RR_MODEL_MAX_RETRIES", 3),
                retry_base_seconds=decimal("RR_MODEL_RETRY_BASE_SECONDS", 1.0),
                retry_max_seconds=decimal("RR_MODEL_RETRY_MAX_SECONDS", 30.0),
                retry_jitter_seconds=decimal("RR_MODEL_RETRY_JITTER_SECONDS", 0.3),
            ),
        )

    def validate(self, strict: bool = True) -> None:
        """strict=False 用于 --cleanup-only：只校验结构性参数，不要求外部凭据。"""
        if strict:
            required = {
                "RR_SFTP_HOST": self.sftp.host,
                "RR_SFTP_USER": self.sftp.username,
                "RR_SFTP_PASSWORD": self.sftp.password,
                "RR_MYSQL_HOST": self.mysql.host,
                "RR_MYSQL_USER": self.mysql.user,
                "RR_MYSQL_PASSWORD": self.mysql.password,
                "RR_MODEL_NAME": self.model.name,
                "RR_MODEL_BASE_URL": self.model.base_url,
                "RR_MODEL_KEY": self.model.api_key,
            }
            missing = sorted(name for name, value in required.items() if not value)
            if missing:
                raise ConfigurationError("缺少必需环境变量：" + ", ".join(missing))
        if not 0 <= self.update_hour <= 23:
            raise ConfigurationError("RR_UPDATE_HOUR 必须在 0~23 之间")
        if self.model.tpm_limit <= 0:
            raise ConfigurationError("RR_MODEL_TPM_LIMIT 必须大于 0")
        if self.model.tpm_window_seconds <= 0:
            raise ConfigurationError("RR_MODEL_TPM_WINDOW_SECONDS 必须大于 0")
        if not 0 < self.model.tpm_safety_ratio <= 1:
            raise ConfigurationError("RR_MODEL_TPM_SAFETY_RATIO 必须在 (0, 1] 之间")
        if self.model.tokens_per_char <= 0:
            raise ConfigurationError("RR_MODEL_TOKENS_PER_CHAR 必须大于 0")
        if self.model.context_window <= self.model.max_output_tokens + 1024:
            raise ConfigurationError("RR_MODEL_CONTEXT_WINDOW 必须大于 RR_MODEL_MAX_OUTPUT_TOKENS + 1024")
        if not 0 < self.model.budget_safety_ratio <= 1:
            raise ConfigurationError("RR_MODEL_BUDGET_SAFETY_RATIO 必须在 (0, 1] 之间")
        if self.model.max_retries < 0 or self.model.max_429_retries < 0:
            raise ConfigurationError("模型重试次数不能为负")
        if self.max_file_process_seconds <= 0:
            raise ConfigurationError("RR_MAX_FILE_PROCESS_SECONDS 必须大于 0")
        if self.failure_retry_interval_seconds <= 0:
            raise ConfigurationError("RR_FAILURE_RETRY_INTERVAL_SECONDS 必须大于 0")
        if self.retention_days < 1:
            raise ConfigurationError("RR_RETENTION_DAYS 必须大于等于 1")
