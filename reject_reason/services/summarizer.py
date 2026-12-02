"""阶段二：按业务统计占比 → 动态分段生成建议 → 动态分层归纳 → TXT / MySQL。

分段不再固定 100 条 / 归纳不再固定 10 条：按「上下文窗口 - 输出预留 -
system - 模板」算出真实 token 预算，按每条实际渲染长度贪心装桶，
短文本一次多装、长文本自动少装，尽量用满上下文、减少分段与归纳轮次。
旧分块尺寸保留为条数硬上限（0 表示不按条数限制）。
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd

from ..models import AnalysisResult, SummaryRecord
from ..prompts import PRODUCT_OPT_PART_PROMPT, PRODUCT_OPT_SUM_PROMPT
from ..settings import Settings
from ..utils.text import chunked
from .token_budget import pack_by_budget, request_budget

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient
    from ..infra.mysql_repository import ResultRepository

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BusinessSummarizer:
    client: "ModelClient"
    settings: Settings
    repository: "ResultRepository"

    async def run(
        self,
        date_str: str,
        csv_path: Path,
        business_types: frozenset,
    ) -> list[Path]:
        settings = self.settings
        df = self._read_details(csv_path)

        # 与白名单取交集；完全没收集到业务类型时用全量白名单兜底
        if business_types:
            selected = sorted(set(business_types) & set(settings.allowed_business_types))
        else:
            selected = sorted(settings.allowed_business_types)
        logger.info("待汇总业务类型: %s", selected)

        txt_paths: list[Path] = []
        for business_type in selected:
            # 仅用于错开秒级文件名时间戳（WA0235{HHMMSS}），不是限流
            await asyncio.sleep(1)
            stamp = datetime.now().strftime("%H%M%S")
            txt_path = settings.txt_path(date_str, stamp)
            ndjson_path = settings.ndjson_path(date_str, stamp)
            data = df[df["业务类型"] == business_type]

            self._write_distribution(txt_path, data)
            await self._write_suggestions(data, ndjson_path)
            final_suggestion = await self._induce(ndjson_path)

            with txt_path.open("a", encoding="utf-8") as file:
                file.write(final_suggestion)

            body = txt_path.read_text(encoding="utf-8")
            txt_path.write_text(
                f"{settings.date_prefix(date_str)}\t{business_type}\t{body}",
                encoding="utf-8",
            )
            logger.info("已生成 %s 业务汇总（%d 条）: %s", business_type, len(data), txt_path)

            record = SummaryRecord(
                date=settings.date_prefix(date_str),
                business_type=business_type,
                number=len(data),
                text=body,
            )
            try:
                await asyncio.to_thread(self.repository.save, record)
            except Exception:
                # 单个业务入库失败不应中断当日其余业务
                logger.exception("入库失败，继续处理其他业务: %s", business_type)
            txt_paths.append(txt_path)

        return txt_paths

    @staticmethod
    def _read_details(csv_path: Path) -> pd.DataFrame:
        columns = list(AnalysisResult.COLUMNS)
        if not csv_path.exists() or csv_path.stat().st_size == 0:
            return pd.DataFrame(columns=columns)
        return pd.read_csv(
            csv_path,
            sep="\t",
            header=None,
            names=columns,
            dtype=str,
            keep_default_na=False,
        )

    @staticmethod
    def _write_distribution(txt_path: Path, data: pd.DataFrame) -> None:
        with txt_path.open("w", encoding="utf-8") as file:
            if data.empty:
                file.write("（当日无数据）\n")
            else:
                proportion = (data["拒绝原因"].value_counts() / len(data)).apply(
                    lambda value: format(value, ".2%")
                )
                for label, percent in proportion.items():
                    file.write(f"{label:<60} {percent:^40}\n")
            file.write("\n\n" + "=" * 80 + "\n\n")

    async def _write_suggestions(self, data: pd.DataFrame, ndjson_path: Path) -> None:
        """按 token 预算把 N 条拒绝理由拼成一份提示词，攒满并发上限后批量调用。"""
        settings = self.settings
        # WA0233 输出标准按列名取值，不依赖位置索引
        pairs = list(zip(data["拒绝原因"], data["分析过程"]))
        lines = [
            f"{index + 1}. {reason}: {process}"  # 序号. 拒绝原因: 分析过程
            for index, (reason, process) in enumerate(pairs)
        ]
        max_items = settings.max_items(settings.summary_chunk_size)
        if settings.dynamic_chunking:
            budget = replace(
                request_budget(settings.model, PRODUCT_OPT_PART_PROMPT),
                max_items=max_items,
            )
            # render 只算「这一行」带来的增量 token；模板固定开销已在预算里扣除
            groups = list(pack_by_budget(lines, render=lambda line: line + "\n", budget=budget))
        else:
            groups = [list(group) for group in chunked(lines, settings.summary_chunk_size or 100)]

        logger.info(
            "分段优化建议：%d 条记录 → %d 段（动态分块=%s，条数上限=%s）",
            len(lines), len(groups), settings.dynamic_chunking, max_items or "不限",
        )
        pending: list[str] = []
        for group in groups:
            payload = "\n".join(group)
            pending.append(PRODUCT_OPT_PART_PROMPT.render(input_str=payload))
            if len(pending) < settings.max_concurrency:
                continue
            await self._flush_suggestions(pending, ndjson_path)
            pending = []
        if pending:
            await self._flush_suggestions(pending, ndjson_path)

    async def _flush_suggestions(self, pending: list[str], ndjson_path: Path) -> None:
        results = await self.client.batch(PRODUCT_OPT_PART_PROMPT, pending)
        with ndjson_path.open("a", encoding="utf-8") as file:
            for text in results:
                file.write(json.dumps({"ai_result": text}, ensure_ascii=False) + "\n")

    async def _induce(self, ndjson_path: Path) -> str:
        """分层归纳：按 token 预算合并建议，直到收敛为 1 条。"""
        settings = self.settings
        items: list[str] = []
        if ndjson_path.exists():
            for line in ndjson_path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                try:
                    payload = json.loads(line)
                except json.JSONDecodeError:
                    continue
                items.append(str(payload.get("ai_result") or ""))

        budget = replace(
            request_budget(settings.model, PRODUCT_OPT_SUM_PROMPT),
            max_items=settings.max_items(settings.induction_batch_size),
        )
        while len(items) > 1:
            if settings.dynamic_chunking:
                groups = list(
                    pack_by_budget(
                        items,
                        render=lambda text: text + "\n-----------\n",
                        budget=budget,
                    )
                )
            else:
                groups = [
                    list(group)
                    for group in chunked(items, settings.induction_batch_size or 10)
                ]
            batches = ["\n-----------\n".join(group) for group in groups]
            merged: list[str] = []
            for group in chunked(batches, settings.max_concurrency):
                user_contents = [PRODUCT_OPT_SUM_PROMPT.render(sum_str=item) for item in group]
                merged.extend(await self.client.batch(PRODUCT_OPT_SUM_PROMPT, user_contents))
            items = merged

        return items[0] if items else ""
