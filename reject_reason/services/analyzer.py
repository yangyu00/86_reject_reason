"""阶段一：逐条识别拒绝原因 → 标签重定位 → 脱敏 → 明细 CSV。"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

import pandas as pd

from ..models import AnalysisResult, AnalyzerOutcome, DialogueRecord
from ..prompts import LABELS, LABEL_RETARGET_PROMPT, REJECTION_REASON_PROMPT
from ..settings import Settings
from ..utils.text import mask_phone_numbers, parse_model_json

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient

logger = logging.getLogger(__name__)

DEFAULT_REASON = "短秒挂机"
INPUT_USECOLS = [0, 1, 2, 3]  # 电话号 / 用户对话 / 客服对话 / 业务类型


@dataclass(frozen=True)
class DialogueAnalyzer:
    client: "ModelClient"
    settings: Settings

    async def run(self, date_str: str) -> AnalyzerOutcome:
        settings = self.settings
        input_path = settings.input_path(date_str)
        csv_path = settings.csv_path(date_str)
        settings.ensure_directories()

        # 下游按位置解析明细文件：直接生成无表头文件，不再「先写表头再删表头」
        pd.DataFrame(columns=list(AnalysisResult.COLUMNS)).to_csv(
            csv_path, index=False, sep="\t", header=False
        )
        logger.info("开始单条对话分析: %s → %s", input_path, csv_path)

        business_types: set[str] = set()
        reader = pd.read_csv(
            input_path,
            chunksize=settings.dialogue_chunk_size,
            header=None,
            usecols=INPUT_USECOLS,
            sep="\t",
            dtype=str,
            keep_default_na=False,
        )
        for chunk in reader:
            await asyncio.sleep(settings.rate_limit_seconds)
            records = [
                DialogueRecord(
                    phone=str(row[0]),
                    user_text=str(row[1]),
                    seat_text=str(row[2]),
                    business_type=str(row[3]).strip(),
                )
                for row in chunk.itertuples(index=False, name=None)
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
                    user_dialogue=mask_phone_numbers(record.user_text),
                    seat_dialogue=mask_phone_numbers(record.seat_text),
                    analytical_process=analysis,
                    reject_reason=reason,
                    business_type=record.business_type,
                )
                for record, analysis, reason in zip(records, analyses, reasons)
            ]
            pd.DataFrame(
                [row.as_row() for row in rows], columns=list(AnalysisResult.COLUMNS)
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
            # 原实现未校验下界，label_idx=0 会被 -1 取到最后一个标签，这里修正
            if 1 <= number <= len(LABELS):
                retargeted.append(LABELS[number - 1])
            else:
                retargeted.append(original)
        return retargeted
