"""跨层传递的数据契约（不可变值对象）。"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

# 输入文件（旧后缀 .AVL、现后缀 .csv，但始终是制表符 \t 分隔、无表头的 TSV，
# 不是逗号分隔的 CSV）的列布局。上游列数会变化，
# 具体按列数映射到规范列名的逻辑见 services/analyzer.py。
INPUT_COLUMNS_4: tuple = ("手机号", "用户对话", "客服对话", "业务类型")
INPUT_COLUMNS_6: tuple = (
    "手机号", "用户对话", "客服对话", "业务类型", "日期", "策略id",
)
INPUT_COLUMNS_8: tuple = (
    "手机号", "用户对话", "客服对话", "分析过程", "拒绝原因",
    "业务类型", "日期", "策略id",
)

# Hive/AVL 导出（旧 .AVL / 现 .csv 后缀）常见的空值标记，读取时统一归一化为空串
NULL_TOKENS: tuple = ("\\N", "NULL", "null")


@dataclass(frozen=True)
class DialogueRecord:
    """输入 TSV 的一行：电话号 / 用户对话 / 客服对话 / 业务类型 / 日期 / 策略id。"""

    phone: str
    user_text: str
    seat_text: str
    business_type: str
    date_value: str = ""
    strategy_id: str = ""


@dataclass(frozen=True)
class AnalysisResult:
    """明细 CSV 的一行（列顺序即下游解析顺序，与输入新契约对齐）。"""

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


@dataclass(frozen=True)
class PipelineResult:
    date_str: str
    csv_path: Path
    txt_paths: tuple
