"""跨层传递的数据契约（不可变值对象）。"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar


@dataclass(frozen=True)
class DialogueRecord:
    """输入 TSV 的一行：电话号 / 用户对话 / 客服对话 / 业务类型。"""

    phone: str
    user_text: str
    seat_text: str
    business_type: str


@dataclass(frozen=True)
class AnalysisResult:
    """明细 CSV 的一行（列顺序即下游解析顺序）。"""

    COLUMNS: ClassVar[tuple] = ("用户对话", "客服对话", "分析过程", "拒绝原因", "业务类型")

    user_dialogue: str
    seat_dialogue: str
    analytical_process: str
    reject_reason: str
    business_type: str

    def as_row(self) -> tuple:
        return (
            self.user_dialogue,
            self.seat_dialogue,
            self.analytical_process,
            self.reject_reason,
            self.business_type,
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


@dataclass(frozen=True)
class PipelineResult:
    date_str: str
    csv_path: Path
    txt_paths: tuple
