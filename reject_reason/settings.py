"""集中配置：运行参数、文件路径工厂与外部连接信息。

- 输入目录为 ``inbox/``，输出固定在 ``output/``；
- 阶段一按「缓冲时间」倒推绝对截止：下一个每日触发点 - 缓冲时间，
  余量留给阶段二与抢占收尾；另留秒级覆盖项便于演练与测试；
- 单次请求的输入长度同时受模型上下文窗口与服务端输入硬上限约束；
- 环境变量用声明表统一读取，默认值只写一次，避免 ``Settings()`` 与
  ``Settings.from_env()`` 两边各写一份随时间漂移；
- 所有凭据只从 ``RR_*`` 环境变量读取，源码不保留明文。
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Mapping

PROJECT_ROOT = Path(__file__).resolve().parent.parent

logger = logging.getLogger(__name__)

# 每日调度周期：缓冲时间以 24 小时为基准倒推阶段一截止。
SCHEDULE_PERIOD_HOURS = 24.0

# 汇总阶段按「当日实际业务类型 ∩ 白名单」取交集。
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
    # context_window：模型标称总上下文（输入 + 输出）
    # max_input_tokens：模型服务端对「单次请求输入 prompt」的硬上限
    context_window: int = 32768
    max_input_tokens: int = 16384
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

    # 缓冲时间：阶段一必须在「下一个每日触发点 - 本值」之前结束单条处理，
    # 例如 RR_UPDATE_HOUR=18、缓冲 4 小时 → 阶段一 14:00 截止，14:00~18:00 留给阶段二。
    stage1_buffer_hours: float = 4.0
    stage1_deadline_seconds: float = 0.0        # >0 时覆盖绝对值（演练/测试用，从启动算）
    stage1_retry_rounds: int = 2                # 有限补跑，不再无限拖到时限
    stage1_retry_interval_seconds: float = 15.0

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
    local_output_dir: Path = PROJECT_ROOT / "output"
    remote_input_dir: str = "/ftpdata2/data_reverse/wangsi/app_file"
    remote_output_dir: str = "/bassgpfs2/data_reverse/wangsi"

    sftp: SftpSettings = field(default_factory=SftpSettings)
    model: ModelSettings = field(default_factory=ModelSettings)

    # 本地 SQLite 汇总库路径；None 表示跟随 local_output_dir/results.db
    sqlite_db_path: Path | None = None

    # ---- 路径工厂 ----
    @staticmethod
    def date_prefix(date_str: str) -> str:
        """14 位时间戳 → 8 位日期，如 20261201000000 → 20261201。"""
        return date_str[:8]

    @property
    def state_dir(self) -> Path:
        """阶段一 checkpoint 跟随 output，便于测试用临时目录整体隔离。"""
        return self.local_output_dir / ".state"

    @property
    def sqlite_path(self) -> Path:
        """汇总结果本地 SQLite 库；未显式配置时跟随 output，便于临时目录隔离。"""
        return self.sqlite_db_path or self.local_output_dir / "results.db"

    def stage1_limit_seconds(self) -> float:
        """无调度上下文（--once / 离线测试）时的固定上限。"""
        if self.stage1_deadline_seconds > 0:
            return self.stage1_deadline_seconds
        return max(0.0, SCHEDULE_PERIOD_HOURS - self.stage1_buffer_hours) * 3600.0

    def stage1_deadline_at(self, trigger: datetime) -> datetime:
        """阶段一绝对截止时刻 = 本轮触发线 - 缓冲时间。"""
        return trigger - timedelta(hours=self.stage1_buffer_hours)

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

    def max_items(self, chunk_size: int) -> int:
        """分块尺寸与全局上限取较小正数；都为 0 表示不按条数硬限。"""
        candidates = [value for value in (chunk_size, self.max_items_per_chunk) if value and value > 0]
        return min(candidates) if candidates else 0

    # ---- 构造与校验 ----
    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        e = env if env is not None else os.environ
        values = {spec.attr: _read_env(e, spec) for spec in _SETTINGS_FIELDS}
        model_values = {spec.attr: _read_env(e, spec) for spec in _MODEL_FIELDS}
        sftp_values = {spec.attr: _read_env(e, spec) for spec in _SFTP_FIELDS}

        raw_types = e.get("RR_BUSINESS_TYPES", "")
        values["allowed_business_types"] = (
            frozenset(part.strip() for part in raw_types.split(",") if part.strip())
            if raw_types
            else DEFAULT_BUSINESS_TYPES
        )
        raw_input_dir = e.get("RR_LOCAL_INPUT_DIR", "")
        values["local_input_dir"] = (
            Path(raw_input_dir) if raw_input_dir else PROJECT_ROOT / "inbox"
        )

        raw_sqlite_db = e.get("RR_SQLITE_DB_PATH", "")
        if raw_sqlite_db:
            sqlite_db_path = Path(raw_sqlite_db)
            if not sqlite_db_path.is_absolute():
                sqlite_db_path = PROJECT_ROOT / sqlite_db_path
            values["sqlite_db_path"] = sqlite_db_path

        values["stage1_buffer_hours"] = _resolve_buffer_hours(e)
        values["sftp"] = SftpSettings(**sftp_values)
        values["model"] = ModelSettings(**model_values)
        return cls(**values)

    def validate(self, strict: bool = True, require_sftp: bool = True) -> None:
        """strict=False 用于 --cleanup-only；require_sftp=False 用于 --serve（纯查询只读）。"""
        if strict:
            required = {
                "RR_MODEL_NAME": self.model.name,
                "RR_MODEL_BASE_URL": self.model.base_url,
                "RR_MODEL_KEY": self.model.api_key,
            }
            if require_sftp:
                required.update({
                    "RR_SFTP_HOST": self.sftp.host,
                    "RR_SFTP_USER": self.sftp.username,
                    "RR_SFTP_PASSWORD": self.sftp.password,
                })
            missing = sorted(name for name, value in required.items() if not value)
            if missing:
                raise ConfigurationError("缺少必需环境变量：" + ", ".join(missing))
        if not 0 <= self.update_hour <= 23:
            raise ConfigurationError("RR_UPDATE_HOUR 必须在 0~23 之间")
        if not 0 <= self.stage1_buffer_hours < SCHEDULE_PERIOD_HOURS:
            raise ConfigurationError(
                f"RR_STAGE1_BUFFER_HOURS 必须在 [0, {SCHEDULE_PERIOD_HOURS:g}) 之间"
            )
        if self.stage1_deadline_seconds < 0:
            raise ConfigurationError("阶段一截止秒数不能为负")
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
        if self.model.max_input_tokens < 0:
            raise ConfigurationError(
                "RR_MODEL_MAX_INPUT_TOKENS 不能为负（0 表示关闭输入硬顶，只按 context_window 计算）"
            )
        if 0 < self.model.max_input_tokens <= self.model.max_output_tokens + 1024:
            raise ConfigurationError(
                "RR_MODEL_MAX_INPUT_TOKENS 必须大于 RR_MODEL_MAX_OUTPUT_TOKENS + 1024，"
                "否则扣掉输出预留后无可用输入预算"
            )
        if not 0 < self.model.budget_safety_ratio <= 1:
            raise ConfigurationError("RR_MODEL_BUDGET_SAFETY_RATIO 必须在 (0, 1] 之间")
        if self.model.max_retries < 0 or self.model.max_429_retries < 0:
            raise ConfigurationError("模型重试次数不能为负")
        if self.retention_days < 1:
            raise ConfigurationError("RR_RETENTION_DAYS 必须大于等于 1")


# ---- 环境变量声明表：一行一个键，类型与默认值集中在这里 ----
@dataclass(frozen=True)
class _EnvField:
    attr: str
    key: str
    default: object
    kind: str = "str"        # str | int | float | bool


_SETTINGS_FIELDS = (
    _EnvField("update_hour", "RR_UPDATE_HOUR", 19, "int"),
    _EnvField("retry_interval_seconds", "RR_RETRY_INTERVAL_SECONDS", 600.0, "float"),
    _EnvField("stage1_deadline_seconds", "RR_STAGE1_DEADLINE_SECONDS", 0.0, "float"),
    _EnvField("stage1_retry_rounds", "RR_STAGE1_RETRY_ROUNDS", 2, "int"),
    _EnvField("stage1_retry_interval_seconds", "RR_STAGE1_RETRY_INTERVAL_SECONDS", 15.0, "float"),
    _EnvField("dialogue_chunk_size", "RR_DIALOGUE_CHUNK_SIZE", 0, "int"),
    _EnvField("summary_chunk_size", "RR_SUMMARY_CHUNK_SIZE", 0, "int"),
    _EnvField("induction_batch_size", "RR_INDUCTION_BATCH_SIZE", 0, "int"),
    _EnvField("max_items_per_chunk", "RR_MAX_ITEMS_PER_CHUNK", 0, "int"),
    _EnvField("dynamic_chunking", "RR_DYNAMIC_CHUNKING", True, "bool"),
    _EnvField("max_concurrency", "RR_MAX_CONCURRENCY", 8, "int"),
    _EnvField("retention_days", "RR_RETENTION_DAYS", 30, "int"),
    _EnvField("retention_dry_run", "RR_RETENTION_DRY_RUN", False, "bool"),
    _EnvField("remote_retention_enabled", "RR_REMOTE_RETENTION_ENABLED", True, "bool"),
    _EnvField("remote_input_dir", "RR_REMOTE_INPUT_DIR", "/ftpdata2/data_reverse/wangsi/app_file"),
    _EnvField("remote_output_dir", "RR_REMOTE_OUTPUT_DIR", "/bassgpfs2/data_reverse/wangsi"),
)

_MODEL_FIELDS = (
    _EnvField("name", "RR_MODEL_NAME", ""),
    _EnvField("base_url", "RR_MODEL_BASE_URL", ""),
    _EnvField("api_key", "RR_MODEL_KEY", ""),
    _EnvField("timeout_seconds", "RR_MODEL_TIMEOUT_SECONDS", 120.0, "float"),
    _EnvField("verify_ssl", "RR_MODEL_VERIFY_SSL", False, "bool"),
    _EnvField("tpm_limit", "RR_MODEL_TPM_LIMIT", 100_000, "int"),
    _EnvField("tpm_window_seconds", "RR_MODEL_TPM_WINDOW_SECONDS", 60.0, "float"),
    _EnvField("tpm_safety_ratio", "RR_MODEL_TPM_SAFETY_RATIO", 0.9, "float"),
    _EnvField("tokens_per_char", "RR_MODEL_TOKENS_PER_CHAR", 1.0, "float"),
    _EnvField("reserve_output_tokens", "RR_MODEL_RESERVE_OUTPUT_TOKENS", 1024, "int"),
    _EnvField("max_429_retries", "RR_MODEL_MAX_429_RETRIES", 3, "int"),
    _EnvField("retry_429_base_seconds", "RR_MODEL_RETRY_429_BASE_SECONDS", 2.0, "float"),
    _EnvField("context_window", "RR_MODEL_CONTEXT_WINDOW", 32768, "int"),
    _EnvField("max_input_tokens", "RR_MODEL_MAX_INPUT_TOKENS", 16384, "int"),
    _EnvField("max_output_tokens", "RR_MODEL_MAX_OUTPUT_TOKENS", 2048, "int"),
    _EnvField("budget_safety_ratio", "RR_MODEL_BUDGET_SAFETY_RATIO", 0.9, "float"),
    _EnvField("max_retries", "RR_MODEL_MAX_RETRIES", 3, "int"),
    _EnvField("retry_base_seconds", "RR_MODEL_RETRY_BASE_SECONDS", 1.0, "float"),
    _EnvField("retry_max_seconds", "RR_MODEL_RETRY_MAX_SECONDS", 30.0, "float"),
    _EnvField("retry_jitter_seconds", "RR_MODEL_RETRY_JITTER_SECONDS", 0.3, "float"),
)

_SFTP_FIELDS = (
    _EnvField("host", "RR_SFTP_HOST", ""),
    _EnvField("port", "RR_SFTP_PORT", 22, "int"),
    _EnvField("username", "RR_SFTP_USER", ""),
    _EnvField("password", "RR_SFTP_PASSWORD", ""),
)

_TRUE_VALUES = {"1", "true", "yes", "on"}


def _read_env(env: Mapping[str, str], spec: _EnvField) -> object:
    raw = env.get(spec.key)
    if raw is None or raw == "":
        return spec.default
    if spec.kind == "str":
        return raw
    if spec.kind == "int":
        return int(raw)
    if spec.kind == "float":
        return float(raw)
    if spec.kind == "bool":
        return raw.strip().lower() in _TRUE_VALUES
    raise ConfigurationError(f"未知的环境变量类型: {spec.kind}")


def _resolve_buffer_hours(env: Mapping[str, str]) -> float:
    """缓冲时间优先读新键；只配了旧键时按「24h 调度周期 - 旧截止小时」换算。"""
    buffer_raw = env.get("RR_STAGE1_BUFFER_HOURS")
    legacy_raw = env.get("RR_STAGE1_DEADLINE_HOURS")
    if buffer_raw not in (None, ""):
        return float(buffer_raw)
    if legacy_raw not in (None, ""):
        hours = max(0.0, SCHEDULE_PERIOD_HOURS - float(legacy_raw))
        logger.info(
            "RR_STAGE1_DEADLINE_HOURS 已废弃，按 24h - %s 换算为缓冲 %.2f 小时；"
            "建议改用 RR_STAGE1_BUFFER_HOURS",
            legacy_raw, hours,
        )
        return hours
    return 4.0
