"""阶段一：逐条识别拒绝原因 → 标签重定位 → 脱敏 → 明细 CSV。"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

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
from ..utils.text import mask_phone_numbers, parse_model_json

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


def normalize_input_chunk(chunk: pd.DataFrame) -> pd.DataFrame:
    """把原始 chunk 按列数映射为规范列，并把 \\N 等空值标记归一化为空串。

    兼容三种上游形态：4 列（旧）、6 列（当前格式，见 io_samples/F0917420261201000000.csv）、
    8 列（上游预留 分析过程 / 拒绝原因）。列数不支持时直接报错，
    避免把新增列错当成业务类型。
    """
    layout = INPUT_LAYOUTS.get(chunk.shape[1])
    if layout is None:
        raise ValueError(
            "输入文件列数异常：期望 4 / 6 / 8 列，实际 "
            f"{chunk.shape[1]} 列；请核对 avl_origin 下的输入文件"
        )
    df = chunk.copy()
    df.columns = list(layout)
    df = df.astype(str).replace({token: "" for token in NULL_TOKENS})
    for column in REQUIRED_INPUT_COLUMNS:
        if column not in df.columns:
            df[column] = ""
    return df


@dataclass(frozen=True)
class DialogueAnalyzer:
    client: "ModelClient"
    settings: Settings

    async def run(self, date_str: str) -> AnalyzerOutcome:
        settings = self.settings
        input_path = settings.input_path(date_str)
        csv_path = settings.csv_path(date_str)
        settings.ensure_directories()

        columns = list(AnalysisResult.COLUMNS)
        # 下游按位置解析明细文件：成品必须无表头（列顺序见 AnalysisResult.COLUMNS）。
        # 直接创建空文件，不经过 pd.DataFrame(columns=...).to_csv：初始化不再依赖 pandas
        # 对空 DataFrame 的写出行为，从源头杜绝首行出现列名。
        csv_path.write_text("", encoding="utf-8")
        logger.info("开始单条对话分析: %s → %s", input_path, csv_path)

        business_types: set[str] = set()
        # 文件名后缀虽为 .csv（旧版 .AVL），内容仍是制表符分隔的 TSV，不是逗号分隔的 CSV
        reader = pd.read_csv(
            input_path,
            chunksize=settings.dialogue_chunk_size,
            header=None,
            sep="\t",
            dtype=str,
            keep_default_na=False,
        )
        for chunk in reader:
            df = normalize_input_chunk(chunk)
            # 限流统一由 ModelClient 内的 TPMLimiter 按 token 用量预约，不再按块固定等待
            records = [
                DialogueRecord(
                    phone=str(row["手机号"]),
                    user_text=str(row["用户对话"]),
                    seat_text=str(row["客服对话"]),
                    business_type=str(row["业务类型"]).strip(),
                    date_value=str(row["日期"]),
                    strategy_id=str(row["策略id"]),
                )
                for _, row in df.iterrows()
            ]
            if not records:
                continue
            business_types.update(record.business_type for record in records)

            user_contents = [
                REJECTION_REASON_PROMPT.render(
                    seat_text=record.seat_text, user_text=record.user_text
                )
                for record in records
            ]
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
                )
                for record, analysis, reason in zip(records, analyses, reasons)
            ]
            pd.DataFrame(
                [row.as_row() for row in rows], columns=columns
            ).to_csv(csv_path, mode="a", header=False, index=False, sep="\t")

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
