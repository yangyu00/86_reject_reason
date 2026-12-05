"""阶段二：按业务类型统计拒绝原因占比 → LLM 优化建议 → WA0235 + 本地 SQLite。

- 分段建议与分层归纳全在内存完成；
- 标准库 ``csv`` + ``Counter`` 流式统计；
- 多业务文件名一次性分配互不冲突的秒级时间戳；
- 单业务建议/入库失败均降级，保证 WA0235 一定生成、一定回传。
"""

from __future__ import annotations

import asyncio
import csv
import logging
from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from ..abort import AbortSignal, TaskAborted, check_abort
from ..models import AnalysisResult, SummaryRecord
from ..prompts import DEFAULT_REASON, PRODUCT_OPT_PART_PROMPT, PRODUCT_OPT_SUM_PROMPT
from ..settings import Settings
from ..utils.text import chunked
from .token_budget import pack_by_budget, request_budget

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient
    from ..infra.sqlite_repository import ResultRepository

logger = logging.getLogger(__name__)

EMPTY_SUGGESTION = "（本业务当日优化建议生成失败，请人工复核）"
_DISTRIBUTION_SEPARATOR = "\n\n" + "=" * 80 + "\n\n"


@dataclass(frozen=True)
class BusinessSummarizer:
    client: "ModelClient"
    settings: Settings
    repository: "ResultRepository"
    # 调度层抢占信号；None 表示 --once / 离线测试，行为不变。
    abort: AbortSignal | None = None

    async def run(
        self,
        date_str: str,
        csv_path: Path,
        business_types: frozenset | None = None,
    ) -> list[Path]:
        check_abort(self.abort)
        settings = self.settings
        allowed = set(settings.allowed_business_types)
        counters, lines_by_business = self._read_details(csv_path, allowed)
        if business_types:
            counters = {key: value for key, value in counters.items() if key in business_types}
            lines_by_business = {
                key: value for key, value in lines_by_business.items() if key in business_types
            }
        selected = sorted(counters)
        if not selected:
            logger.warning("[%s] 无可汇总的当日明细，跳过 WA0235 生成", date_str)
            return []

        logger.info("待汇总业务类型（按当日实际明细 ∩ 白名单）: %s", selected)
        stamps = self._allocate_stamps(len(selected))
        records: list[SummaryRecord] = []
        txt_paths: list[Path] = []

        for business_type, stamp in zip(selected, stamps):
            check_abort(self.abort)
            counter = counters[business_type]
            lines = lines_by_business.get(business_type, [])
            body = self._distribution(counter) + _DISTRIBUTION_SEPARATOR + await self._suggestions(lines)
            check_abort(self.abort)
            txt_path = settings.txt_path(date_str, stamp)
            txt_path.write_text(
                f"{settings.date_prefix(date_str)}\t{business_type}\t{body}",
                encoding="utf-8",
            )
            records.append(
                SummaryRecord(
                    date=settings.date_prefix(date_str),
                    business_type=business_type,
                    number=sum(counter.values()),
                    text=body,
                )
            )
            txt_paths.append(txt_path)
            logger.info(
                "已生成 %s 业务汇总（%d 条）: %s",
                business_type, sum(counter.values()), txt_path,
            )

        check_abort(self.abort)
        try:
            await asyncio.to_thread(self.repository.save_all, records)
        except TaskAborted:
            raise
        except Exception:
            # 数据库不可用时不能阻塞 WA0235 回传
            logger.exception("汇总结果整体入库失败，WA0235 仍会回传")
        return txt_paths

    # ---- 读取与统计（标准库流式） ----
    @staticmethod
    def _read_details(
        csv_path: Path, allowed: set[str]
    ) -> tuple[dict[str, Counter], dict[str, list[str]]]:
        counters: dict[str, Counter] = {}
        lines_by_business: dict[str, list[str]] = {}
        if not csv_path.exists() or csv_path.stat().st_size == 0:
            return counters, lines_by_business
        with csv_path.open("r", encoding="utf-8", newline="") as file:
            for row in csv.reader(file, delimiter="\t"):
                if len(row) != len(AnalysisResult.COLUMNS):
                    continue
                reason = row[4] or DEFAULT_REASON
                process = row[3]
                business_type = row[5]
                if allowed and business_type not in allowed:
                    continue
                counters.setdefault(business_type, Counter())[reason] += 1
                bucket = lines_by_business.setdefault(business_type, [])
                bucket.append(f"{len(bucket) + 1}. {reason}: {process}")
        return counters, lines_by_business

    @staticmethod
    def _distribution(counter: Counter) -> str:
        """占比分布：标签左对齐 60 + 1 空格 + 百分比居中 40，行尾换行。"""
        total = sum(counter.values())
        if total == 0:
            return "（当日无数据）\n"
        return "".join(
            f"{label:<60} {format(count / total, '.2%'):^40}\n"
            for label, count in counter.most_common()
        )

    # ---- 文件名 ----
    @staticmethod
    def _allocate_stamps(count: int) -> list[str]:
        """一次分配 count 个不重复的 HHMMSS，不 sleep、不覆盖同日产物。"""
        base = datetime.now()
        used: set[str] = set()
        stamps: list[str] = []
        offset = 0
        while len(stamps) < count:
            stamp = (base + timedelta(seconds=offset)).strftime("%H%M%S")
            offset += 1
            if stamp in used:
                continue
            used.add(stamp)
            stamps.append(stamp)
        return stamps

    # ---- 建议生成（内存分段 + 分层归纳） ----
    async def _call(self, prompt, contents: list[str]) -> list[str]:
        if not contents:
            return []
        try:
            return await self.client.batch(prompt, contents)
        except Exception:
            logger.exception("优化建议模型调用失败，本批降级为空")
            return [""] * len(contents)

    async def _suggestions(self, lines: list[str]) -> str:
        if not lines:
            return ""
        settings = self.settings
        max_items = settings.max_items(settings.summary_chunk_size)
        # 单次请求的有效窗口已取 min(context_window, max_input_tokens)，
        # 动态装桶与最终渲染都按同一份预算，避免「估算 32K、实际只收 16K」。
        part_budget = replace(
            request_budget(settings.model, PRODUCT_OPT_PART_PROMPT),
            max_items=max_items,
        )
        if settings.dynamic_chunking:
            groups = list(
                pack_by_budget(
                    lines,
                    render=lambda line: line + "\n",
                    budget=part_budget,
                    clip_item=lambda line, n: line[:n],
                )
            )
        else:
            groups = [
                list(group)
                for group in chunked(lines, settings.summary_chunk_size or 100)
            ]
        logger.info(
            "分段优化建议：%d 条记录 → %d 段（动态分块=%s，并发=%d，"
            "单次输入上限=%d tokens，可用内容预算=%d tokens）",
            len(lines), len(groups), settings.dynamic_chunking, settings.max_concurrency,
            part_budget.effective_window, part_budget.usable,
        )

        pending: list[str] = []
        suggestions: list[str] = []
        for group in groups:
            # 静态分块不按 token 装桶，这里统一做最后一道裁剪兜底。
            pending.append(
                PRODUCT_OPT_PART_PROMPT.render(
                    input_str=part_budget.clip("\n".join(group))
                )
            )
            if len(pending) >= settings.max_concurrency:
                suggestions.extend(await self._call(PRODUCT_OPT_PART_PROMPT, pending))
                pending = []
        if pending:
            suggestions.extend(await self._call(PRODUCT_OPT_PART_PROMPT, pending))
        suggestions = [text.strip() for text in suggestions if text and text.strip()]
        if not suggestions:
            return EMPTY_SUGGESTION

        # 分层归纳，直到收敛为 1 条；无法收敛时直接拼接，避免死循环
        induce_budget = replace(
            request_budget(settings.model, PRODUCT_OPT_SUM_PROMPT),
            max_items=settings.max_items(settings.induction_batch_size),
        )
        rounds = 0
        while len(suggestions) > 1 and rounds < 20:
            rounds += 1
            if settings.dynamic_chunking:
                buckets = list(
                    pack_by_budget(
                        suggestions,
                        render=lambda text: text + "\n-----------\n",
                        budget=induce_budget,
                        clip_item=lambda text, n: text[:n],
                    )
                )
            else:
                buckets = [
                    list(group)
                    for group in chunked(suggestions, settings.induction_batch_size or 10)
                ]
            batches = ["\n-----------\n".join(group) for group in buckets]
            merged: list[str] = []
            for group in chunked(batches, settings.max_concurrency):
                contents = [
                    PRODUCT_OPT_SUM_PROMPT.render(sum_str=induce_budget.clip(item))
                    for item in group
                ]
                merged.extend(await self._call(PRODUCT_OPT_SUM_PROMPT, contents))
            merged = [text.strip() for text in merged if text and text.strip()]
            if not merged:
                return EMPTY_SUGGESTION
            if len(merged) >= len(suggestions):
                return "\n-----------\n".join(merged).rstrip("\n")
            suggestions = merged
        return suggestions[0] if suggestions else EMPTY_SUGGESTION
