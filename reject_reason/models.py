"""跨层传递的数据契约（不可变值对象）。"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar

# 上游输入标准：io_samples/F0917420261201000000.csv。
# 后缀虽为 .csv，内容仍是制表符分隔、无表头的 TSV，固定 6 列。
INPUT_COLUMNS: tuple = (
    "手机号", "用户对话", "客服对话", "业务类型", "日期", "策略id",
)

# 输入中的空值标记，读取时统一归一化为空串
NULL_TOKENS: tuple = ("\\N", "NULL", "null")


@dataclass(frozen=True)
class DialogueRecord:
    """输入 TSV 的一行，列顺序见 INPUT_COLUMNS。"""

    phone: str
    user_text: str
    seat_text: str
    business_type: str
    date_value: str = ""
    strategy_id: str = ""


@dataclass(frozen=True)
class AnalysisResult:
    """明细输出的一行；输出标准见 io_samples/WA023320261201000000.csv。

    COLUMNS 即输出列顺序：固定 8 列、制表符分隔、无表头。
    """

    COLUMNS: ClassVar[tuple] = (
        "手机号", "用户对话", "客服对话", "分析过程", "拒绝原因",
        "业务类型", "日期", "策略id",
    )

    phone: str
    user_dialogue: str
    seat_dialogue: str
    analytical_process: str
    reject_reason: str
    business_type: str
    date_value: str = ""
    strategy_id: str = ""

    def as_row(self) -> tuple:
        return (
            self.phone,
            self.user_dialogue,
            self.seat_dialogue,
            self.analytical_process,
            self.reject_reason,
            self.business_type,
            self.date_value,
            self.strategy_id,
        )


@dataclass(frozen=True)
class SummaryRecord:
    """写入 MySQL ABtext 的一行。"""

    date: str
    business_type: str
    number: int
    text: str


@dataclass(frozen=True)
class AnalyzerOutcome:
    csv_path: Path
    business_types: frozenset
    failed_count: int = 0
    retried_count: int = 0
    duration_seconds: float = 0.0
    incomplete: bool = False


@dataclass(frozen=True)
class PipelineResult:
    date_str: str
    csv_path: Path
    txt_paths: tuple
    metrics: dict = field(default_factory=dict)
