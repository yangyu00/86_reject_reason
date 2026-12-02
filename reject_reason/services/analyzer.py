"""阶段一：逐条识别拒绝原因 → 标签重定位 → 脱敏 → 明细 CSV。"""

from __future__ import annotations

import csv
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Iterator, Sequence

import pandas as pd

from ..models import (
    AnalysisResult,
    AnalyzerOutcome,
    DialogueRecord,
    INPUT_COLUMNS_4,
    INPUT_COLUMNS_6,
    INPUT_COLUMNS_8,
    NULL_TOKENS,
)
from ..prompts import LABELS, LABEL_RETARGET_PROMPT, REJECTION_REASON_PROMPT
from ..settings import Settings
from ..utils.text import batched, mask_phone_numbers, parse_model_json

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient

logger = logging.getLogger(__name__)

DEFAULT_REASON = "短秒挂机"

# 输入文件列数 → 列名。上游列数变化只改这里，不再用 usecols 硬编码位置。
# 4 列：旧格式；6 列：当前格式（旧 .AVL / 现 .csv 后缀，分隔符仍是 \t，新增 日期 / 策略id）；
# 8 列：上游预留了待填的 分析过程 / 拒绝原因。
INPUT_LAYOUTS: dict[int, tuple[str, ...]] = {
    4: INPUT_COLUMNS_4,
    6: INPUT_COLUMNS_6,
    8: INPUT_COLUMNS_8,
}

# 分析中真正用到的规范列，缺列时补空串
REQUIRED_INPUT_COLUMNS: tuple[str, ...] = (
    "手机号", "用户对话", "客服对话", "业务类型", "日期", "策略id",
)


def normalize_input_row(row: Sequence[str]) -> DialogueRecord:
    """单行无表头 TSV → 规范记录；列布局校验与 \\N 归一化的唯一入口。

    兼容 4 / 6 / 8 列上游形态；列数不支持时直接报错，避免把新增列错当成业务类型。
    """
    layout = INPUT_LAYOUTS.get(len(row))
    if layout is None:
        raise ValueError(
            "输入文件列数异常：期望 4 / 6 / 8 列，实际 "
            f"{len(row)} 列；请核对 avl_origin 下的输入文件"
        )
    values = {
        name: ("" if value in NULL_TOKENS else value)
        for name, value in zip(layout, row)
    }
    return DialogueRecord(
        phone=values.get("手机号", ""),
        user_text=values.get("用户对话", ""),
        seat_text=values.get("客服对话", ""),
        business_type=values.get("业务类型", "").strip(),
        date_value=values.get("日期", ""),
        strategy_id=values.get("策略id", ""),
    )


def iter_input_batches(path: Path, chunk_size: int) -> Iterator[list[DialogueRecord]]:
    """流式读取无表头 TSV，按 chunk_size 产出记录批次。

    文件名后缀虽为 .csv（旧版 .AVL），内容仍是制表符分隔的 TSV。
    逐行解析、不推断 dtype、不解释表头，内存只保留当前批次；空行自动跳过。
    """
    with path.open("r", encoding="utf-8", newline="") as file:
        rows = (row for row in csv.reader(file, delimiter="\t") if row)
        for batch in batched(rows, chunk_size):
            yield [normalize_input_row(row) for row in batch]


def normalize_input_chunk(chunk: pd.DataFrame) -> pd.DataFrame:
    """DataFrame 兼容入口：逐行复用 normalize_input_row 再组装成 6 列规范表。

    主流程已改为 iter_input_batches 流式读取；此函数保留给测试 / 外部按列核验，
    与流式路径共用同一套列布局与归一化规则。
    """
    records = [
        normalize_input_row([str(value) for value in row])
        for row in chunk.itertuples(index=False, name=None)
    ]
    return pd.DataFrame(
        [
            {
                "手机号": record.phone,
                "用户对话": record.user_text,
                "客服对话": record.seat_text,
                "业务类型": record.business_type,
                "日期": record.date_value,
                "策略id": record.strategy_id,
            }
            for record in records
        ],
        columns=list(REQUIRED_INPUT_COLUMNS),
    )


@dataclass(frozen=True)
class DialogueAnalyzer:
    client: "ModelClient"
    settings: Settings

    async def run(self, date_str: str) -> AnalyzerOutcome:
        settings = self.settings
        input_path = settings.input_path(date_str)
        csv_path = settings.csv_path(date_str)
        settings.ensure_directories()

        # 同日重跑时清掉旧明细，避免追加到上一次结果。
        # 不预创建空文件：只有真要写第一行记录时才打开输出流；空输入则文件保持不存在，
        # 下游 _read_details 与 SFTP 回传都已有「文件不存在」兜底。
        csv_path.unlink(missing_ok=True)
        logger.info("开始单条对话分析: %s → %s", input_path, csv_path)

        business_types: set[str] = set()
        output = None
        writer = None
        try:
            for records in iter_input_batches(input_path, settings.dialogue_chunk_size):
                business_types.update(record.business_type for record in records)

                user_contents = [
                    REJECTION_REASON_PROMPT.render(
                        seat_text=record.seat_text, user_text=record.user_text
                    )
                    for record in records
                ]
                # 限流统一由 ModelClient 内的 TPMLimiter 按 token 用量预约
                raw_results = await self.client.batch(REJECTION_REASON_PROMPT, user_contents)

                reasons: list[str] = []
                analyses: list[str] = []
                for raw in raw_results:
                    parsed = parse_model_json(raw)
                    reasons.append(str(parsed.get("reject_reason") or DEFAULT_REASON))
                    analyses.append(str(parsed.get("analytical_process") or ""))

                reasons = await self._retarget(reasons)
                rows = [
                    AnalysisResult(
                        phone=record.phone,
                        user_dialogue=mask_phone_numbers(record.user_text),
                        seat_dialogue=mask_phone_numbers(record.seat_text),
                        analytical_process=analysis,
                        reject_reason=reason,
                        business_type=record.business_type,
                        date_value=record.date_value,
                        strategy_id=record.strategy_id,
                    ).as_row()
                    for record, analysis, reason in zip(records, analyses, reasons)
                ]

                if writer is None:
                    output = csv_path.open("w", encoding="utf-8", newline="")
                    writer = csv.writer(output, delimiter="\t", lineterminator="\n")
                # csv.writer 没有 header 概念，写入的第一行必然是数据行；
                # 列顺序由 AnalysisResult.as_row() 唯一决定。
                writer.writerows(rows)
        finally:
            if output is not None:
                output.close()

        logger.info("单条对话分析完毕，共 %d 种业务类型", len(business_types))
        return AnalyzerOutcome(csv_path=csv_path, business_types=frozenset(business_types))

    async def _retarget(self, reasons: list[str]) -> list[str]:
        """把自由标签映射到标准标签序号；越界或异常保留原标签。"""
        labels_text = "\n".join(f"{index + 1}. {label}" for index, label in enumerate(LABELS))
        user_contents = [
            LABEL_RETARGET_PROMPT.render(output_labels=labels_text, input_label=reason)
            for reason in reasons
        ]
        raw_results = await self.client.batch(LABEL_RETARGET_PROMPT, user_contents)

        retargeted: list[str] = []
        for original, raw in zip(reasons, raw_results):
            index = parse_model_json(raw).get("label_idx")
            try:
                number = int(index)
            except (TypeError, ValueError):
                retargeted.append(original)
                continue
            if 1 <= number <= len(LABELS):
                retargeted.append(LABELS[number - 1])
            else:
                retargeted.append(original)
        return retargeted
