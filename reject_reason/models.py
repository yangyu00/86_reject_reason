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
    """写入本地 SQLite daily_rejection_summary 表的一行。"""

    date: str
    business_type: str
    number: int
    text: str


@dataclass(frozen=True)
class Stage1Outcome:
    """阶段一结果；``partial=True`` 表示按硬截止/失败做了部分交付。"""

    csv_path: Path
    total_rows: int
    processed_rows: int
    unprocessed_rows: int
    partial: bool
    deadline_hit: bool
    duration_seconds: float
    retry_rounds: int
    business_types: frozenset


@dataclass(frozen=True)
class PipelineResult:
    date_str: str
    csv_path: Path
    txt_paths: tuple
    metrics: dict = field(default_factory=dict)
