"""集中配置：运行参数、文件路径工厂与外部连接信息。

重构要点：
- 输入目录由 ``avl_origin/`` 改为语义清晰的 ``inbox/``；**输出仍固定在 ``output/``**；
- 阶段一硬截止按「小时」配置（默认 20 小时），另留秒级覆盖项便于演练与测试；
- 所有凭据只从 ``RR_*`` 环境变量读取，源码不保留明文。
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# 上游外呼策略口径 + 历史口径的并集。汇总阶段按「当日实际业务类型 ∩ 白名单」取交集。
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

    # TPM 自适应限流：按用量预约
    tpm_limit: int = 100_000
    tpm_window_seconds: float = 60.0
    tpm_safety_ratio: float = 0.9
    tokens_per_char: float = 1.0
    reserve_output_tokens: int = 1024
    max_429_retries: int = 3
    retry_429_base_seconds: float = 2.0

    # 上下文动态分块
    context_window: int = 32768
    max_output_tokens: int = 2048
    budget_safety_ratio: float = 0.9

    # 通用重试（网络抖动 / 5xx / 空返回 / JSON 不合规）
    max_retries: int = 3
    retry_base_seconds: float = 1.0
    retry_max_seconds: float = 30.0
    retry_jitter_seconds: float = 0.3


@dataclass(frozen=True)
class Settings:
    # 调度
    update_hour: int = 19
    retry_interval_seconds: float = 600.0

    # 阶段一硬截止：20 小时内没跑完单条处理即终止，按已处理部分交付并进入阶段二
    stage1_deadline_hours: float = 20.0
    stage1_deadline_seconds: float = 0.0        # >0 时覆盖 hours（演练/测试用）
    stage1_retry_rounds: int = 2                # 有限补跑，不再无限拖到时限
    stage1_retry_interval_seconds: float = 15.0
    stage2_deadline_seconds: float = 0.0        # 0 = 阶段二不限时（仍会降级兜底）

    # 分块与并发
    dialogue_chunk_size: int = 0
    summary_chunk_size: int = 0
    induction_batch_size: int = 0
    max_items_per_chunk: int = 0
    dynamic_chunking: bool = True
    max_concurrency: int = 8
    allowed_business_types: frozenset = DEFAULT_BUSINESS_TYPES

    # 保留期清理
    retention_days: int = 30
    retention_dry_run: bool = False
    remote_retention_enabled: bool = True

    # 文件命名契约（下游按位置解析，勿随意修改）
    input_prefix: str = "F09174"
    output_csv_prefix: str = "WA0233"
    output_txt_prefix: str = "WA0235"
    input_suffix: str = "csv"                 # 后缀 .csv，内容是 \t 分隔无表头 TSV

    local_input_dir: Path = PROJECT_ROOT / "inbox"
    local_output_dir: Path = PROJECT_ROOT / "output"   # 唯一不动的约定：输出放 output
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
        """阶段一 checkpoint 跟随 output，便于测试用临时目录整体隔离。"""
        return self.local_output_dir / ".state"

    def stage1_limit_seconds(self) -> float:
        return (
            self.stage1_deadline_seconds
            if self.stage1_deadline_seconds > 0
            else self.stage1_deadline_hours * 3600.0
        )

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

    def checkpoint_path(self, date_str: str) -> Path:
        return self.state_dir / f"stage1_{self.date_prefix(date_str)}.db"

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

        raw_types = text("RR_BUSINESS_TYPES")
        allowed = (
            frozenset(part.strip() for part in raw_types.split(",") if part.strip())
            if raw_types
            else DEFAULT_BUSINESS_TYPES
        )
        raw_input_dir = text("RR_LOCAL_INPUT_DIR")
        input_dir = Path(raw_input_dir) if raw_input_dir else PROJECT_ROOT / "inbox"

        return cls(
            update_hour=integer("RR_UPDATE_HOUR", 19),
            retry_interval_seconds=decimal("RR_RETRY_INTERVAL_SECONDS", 600.0),
            stage1_deadline_hours=decimal("RR_STAGE1_DEADLINE_HOURS", 20.0),
            stage1_deadline_seconds=decimal("RR_STAGE1_DEADLINE_SECONDS", 0.0),
            stage1_retry_rounds=integer("RR_STAGE1_RETRY_ROUNDS", 2),
            stage1_retry_interval_seconds=decimal("RR_STAGE1_RETRY_INTERVAL_SECONDS", 15.0),
            stage2_deadline_seconds=decimal("RR_STAGE2_DEADLINE_SECONDS", 0.0),
            dialogue_chunk_size=integer("RR_DIALOGUE_CHUNK_SIZE", 0),
            summary_chunk_size=integer("RR_SUMMARY_CHUNK_SIZE", 0),
            induction_batch_size=integer("RR_INDUCTION_BATCH_SIZE", 0),
            max_items_per_chunk=integer("RR_MAX_ITEMS_PER_CHUNK", 0),
            dynamic_chunking=boolean("RR_DYNAMIC_CHUNKING", True),
            max_concurrency=integer("RR_MAX_CONCURRENCY", 8),
            allowed_business_types=allowed,
            retention_days=integer("RR_RETENTION_DAYS", 30),
            retention_dry_run=boolean("RR_RETENTION_DRY_RUN", False),
            remote_retention_enabled=boolean("RR_REMOTE_RETENTION_ENABLED", True),
            local_input_dir=input_dir,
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
        if self.stage1_deadline_hours <= 0:
            raise ConfigurationError("RR_STAGE1_DEADLINE_HOURS 必须大于 0")
        if self.stage1_deadline_seconds < 0 or self.stage2_deadline_seconds < 0:
            raise ConfigurationError("阶段截止秒数不能为负")
        if self.stage1_retry_rounds < 0:
            raise ConfigurationError("RR_STAGE1_RETRY_ROUNDS 不能为负")
        if self.stage1_retry_interval_seconds <= 0:
            raise ConfigurationError("RR_STAGE1_RETRY_INTERVAL_SECONDS 必须大于 0")
        if self.max_concurrency < 1:
            raise ConfigurationError("RR_MAX_CONCURRENCY 必须大于等于 1")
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
        if self.retention_days < 1:
            raise ConfigurationError("RR_RETENTION_DAYS 必须大于等于 1")
