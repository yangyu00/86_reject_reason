"""阶段二：按业务类型统计拒绝原因占比 → LLM 优化建议 → WA0235 + 本地 SQLite。

- WA0233 **只读一遍**：一边用 ``Counter`` 统计占比，一边把明细按业务溢出到
  临时 spool 文件；随后逐业务流式分块读回，任意时刻内存只持有当前桶 + 在途任务，
  不再把全部 ``序号. 原因: 分析过程`` 常驻内存；
- 所有业务共用**一个有界任务池**：并发上限由 ``max_concurrency`` 统一控制，
  单条完成即补位，消除「凑满一批才发、等最慢那条拖住整批」的队头阻塞；
- 多业务文件名一次性分配互不冲突的秒级时间戳；
- 单业务建议/入库失败均降级，保证 WA0235 一定生成、一定回传。
"""

from __future__ import annotations

import asyncio
import csv
import itertools
import logging
import tempfile
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Hashable, Iterable, Iterator

from ..abort import AbortSignal, TaskAborted, check_abort
from ..models import AnalysisResult, SummaryRecord
from ..prompts import DEFAULT_REASON, PRODUCT_OPT_PART_PROMPT, PRODUCT_OPT_SUM_PROMPT
from ..settings import Settings
from ..utils.text import batched, chunked
from .token_budget import TokenBudget, pack_by_budget, request_budget

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient
    from ..infra.sqlite_repository import ResultRepository

logger = logging.getLogger(__name__)

EMPTY_SUGGESTION = "（本业务当日优化建议生成失败，请人工复核）"
# 当日完全没有可分析明细时，占位 WA0235 的业务类型标记。
# 不写入 daily_rejection_summary，仅用于保证「每天都有回传文件」，不污染查询库业务白名单。
EMPTY_BUSINESS_TYPE = "（当日无数据）"
FALLBACK_SUGGESTION = (
    "### 综合优化建议\n"
    "（当日无可分析明细，或模型调用全部失败 / 阶段一异常；未生成优化建议，请人工复核）"
)
_DISTRIBUTION_SEPARATOR = "\n\n" + "=" * 80 + "\n\n"
_INDUCE_SEPARATOR = "\n-----------\n"
Key = Hashable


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
        records: list[SummaryRecord] = []
        txt_paths: list[Path] = []

        with tempfile.TemporaryDirectory(prefix="rr-stage2-") as tmp_name:
            counters, spools = self._spool_details(csv_path, allowed, Path(tmp_name))
            if business_types:
                counters = {
                    key: value for key, value in counters.items() if key in business_types
                }
            selected = sorted(counters)
            if not selected:
                logger.warning("[%s] 无可汇总的当日明细，跳过 WA0235 生成", date_str)
                return []

            logger.info("待汇总业务类型（按当日实际明细 ∩ 白名单）: %s", selected)
            part_budget = self._part_budget()
            jobs = itertools.chain.from_iterable(
                self._part_jobs(
                    business_type,
                    self._iter_spool_lines(spools[business_type]),
                    part_budget,
                )
                for business_type in selected
                if business_type in spools
            )
            check_abort(self.abort)
            flat = await self._pool(PRODUCT_OPT_PART_PROMPT, jobs)
            logger.info(
                "分段优化建议：%d 个业务 → %d 段（并发上限=%d，单次输入上限=%d tokens）",
                len(selected), len(flat), settings.max_concurrency,
                part_budget.effective_window,
            )

            grouped: dict[Key, list[str]] = defaultdict(list)
            for business_type, text in flat:
                if text and text.strip():
                    grouped[business_type].append(text.strip())
            suggestions = await self._collapse(
                {bt: grouped.get(bt, []) for bt in selected},
                self._induce_budget(),
            )
            check_abort(self.abort)

            stamps = self._allocate_stamps(len(selected))
            for business_type, stamp in zip(selected, stamps):
                check_abort(self.abort)
                counter = counters[business_type]
                body = (
                    self._distribution(counter)
                    + _DISTRIBUTION_SEPARATOR
                    + suggestions.get(business_type, EMPTY_SUGGESTION)
                )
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

    # ---- 读取与统计（WA0233 只读一遍） ----
    @staticmethod
    def _spool_details(
        csv_path: Path, allowed: set[str], tmpdir: Path
    ) -> tuple[dict[str, Counter], dict[str, Path]]:
        """一遍扫描 WA0233：统计占比，并把明细按业务写到临时 spool 文件。

        spool 用 csv.writer 落盘，字段内含换行/制表符也不会破坏记录边界。
        """
        counters: dict[str, Counter] = {}
        spools: dict[str, Path] = {}
        handles: dict[str, tuple] = {}
        if not csv_path.exists() or csv_path.stat().st_size == 0:
            return counters, spools
        try:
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
                    if business_type not in handles:
                        path = tmpdir / f"spool_{len(handles)}.tsv"
                        fh = path.open("w", encoding="utf-8", newline="")
                        handles[business_type] = (path, fh, csv.writer(fh, delimiter="\t", lineterminator="\n"))
                    handles[business_type][2].writerow([reason, process])
            for _, fh, _ in handles.values():
                fh.close()
            spools = {bt: item[0] for bt, item in handles.items()}
            return counters, spools
        except BaseException:
            for _, fh, _ in handles.values():
                fh.close()
            raise

    @staticmethod
    def _iter_spool_lines(path: Path) -> Iterator[str]:
        """按业务惰性读回明细，编号与旧实现一致（从 1 起）。"""
        with path.open("r", encoding="utf-8", newline="") as file:
            for index, row in enumerate(csv.reader(file, delimiter="\t"), 1):
                if len(row) != 2:
                    continue
                yield f"{index}. {row[0]}: {row[1]}"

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
    def fallback_body() -> str:
        """占位 WA0235 正文：与真实产物同构的三段格式，末尾不换行。"""
        return (
            BusinessSummarizer._distribution(Counter())
            + _DISTRIBUTION_SEPARATOR
            + FALLBACK_SUGGESTION
        )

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

    # ---- 预算 ----
    def _part_budget(self) -> TokenBudget:
        return replace(
            request_budget(self.settings.model, PRODUCT_OPT_PART_PROMPT),
            max_items=self.settings.max_items(self.settings.summary_chunk_size),
        )

    def _induce_budget(self) -> TokenBudget:
        return replace(
            request_budget(self.settings.model, PRODUCT_OPT_SUM_PROMPT),
            max_items=self.settings.max_items(self.settings.induction_batch_size),
        )

    # ---- 提示词装桶（惰性） ----
    def _part_jobs(
        self, business: Key, lines: Iterable[str], budget: TokenBudget
    ) -> Iterator[tuple[Key, str]]:
        if self.settings.dynamic_chunking:
            groups: Iterable[Iterable[str]] = pack_by_budget(
                lines,
                render=lambda line: line + "\n",
                budget=budget,
                clip_item=lambda line, n: line[:n],
            )
        else:
            size = self.settings.summary_chunk_size or 100
            if self.settings.max_items_per_chunk > 0:
                size = min(size, self.settings.max_items_per_chunk)
            groups = batched(iter(lines), size)
        for group in groups:
            yield business, PRODUCT_OPT_PART_PROMPT.render(
                input_str=budget.clip("\n".join(group))
            )

    def _induce_contents(
        self, suggestions: list[str], budget: TokenBudget
    ) -> list[str]:
        if self.settings.dynamic_chunking:
            buckets: Iterable[Iterable[str]] = pack_by_budget(
                suggestions,
                render=lambda text: text + _INDUCE_SEPARATOR,
                budget=budget,
                clip_item=lambda text, n: text[:n],
            )
        else:
            buckets = chunked(
                suggestions, self.settings.induction_batch_size or 10
            )
        return [
            PRODUCT_OPT_SUM_PROMPT.render(
                sum_str=budget.clip(_INDUCE_SEPARATOR.join(group))
            )
            for group in buckets
        ]

    # ---- 有界任务池 ----
    async def _pool(
        self, prompt, jobs: Iterable[tuple[Key, str]]
    ) -> list[tuple[Key, str]]:
        """所有业务共享一个池：恒定在途、单条完成即补位、结果按输入顺序返回。

        ``jobs`` 是惰性可迭代对象，池边消费边提交，因此内存随「在途任务数」
        而非明细总行数增长。
        """
        limit = max(1, self.settings.max_concurrency)
        iterator = iter(jobs)
        counter = itertools.count()
        results: dict[int, tuple[Key, str]] = {}
        pending: set[asyncio.Task] = set()

        async def invoke(idx: int, key: Key, content: str) -> tuple[int, Key, str]:
            try:
                texts = await self.client.batch(prompt, [content])
                return idx, key, (texts[0] if texts else "")
            except Exception:
                logger.exception("优化建议模型调用失败，该段降级为空")
                return idx, key, ""

        def spawn() -> None:
            # 被抢占后不再提交新请求；已在途的让它自然收尾。
            if self.abort is not None and self.abort.aborted:
                return
            try:
                key, content = next(iterator)
            except StopIteration:
                return
            idx = next(counter)
            pending.add(asyncio.create_task(invoke(idx, key, content)))

        try:
            for _ in range(limit):
                spawn()
            while pending:
                done, pending = await asyncio.wait(
                    pending, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    idx, key, text = task.result()
                    results[idx] = (key, text)
                    spawn()
        finally:
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        return [results[i] for i in sorted(results)]

    # ---- 分层归纳（多业务共用同一个池） ----
    async def _collapse(
        self,
        groups: dict[Key, list[str]],
        budget: TokenBudget,
    ) -> dict[Key, str]:
        result: dict[Key, str] = {}
        active: dict[Key, list[str]] = {}
        for key, texts in groups.items():
            if not texts:
                result[key] = EMPTY_SUGGESTION
            elif len(texts) == 1:
                result[key] = texts[0]
            else:
                active[key] = texts

        for _ in range(20):
            if not active:
                break
            jobs = (
                (key, content)
                for key, texts in active.items()
                for content in self._induce_contents(texts, budget)
            )
            flat = await self._pool(PRODUCT_OPT_SUM_PROMPT, jobs)
            merged_by: dict[Key, list[str]] = defaultdict(list)
            for key, text in flat:
                if text and text.strip():
                    merged_by[key].append(text.strip())
            nxt: dict[Key, list[str]] = {}
            for key, texts in active.items():
                merged = merged_by.get(key, [])
                if not merged:
                    result[key] = EMPTY_SUGGESTION
                elif len(merged) >= len(texts):
                    # 无法收敛时直接拼接，避免死循环
                    result[key] = _INDUCE_SEPARATOR.join(merged).rstrip("\n")
                else:
                    nxt[key] = merged
            active = nxt

        for key, texts in active.items():
            result[key] = texts[0] if texts else EMPTY_SUGGESTION
        return result

    # ---- 单业务入口（离线测试 / 兼容保留） ----
    async def _suggestions(self, lines: Iterable[str]) -> str:
        part_budget = self._part_budget()
        jobs = self._part_jobs(None, lines, part_budget)
        flat = await self._pool(PRODUCT_OPT_PART_PROMPT, jobs)
        if not flat:
            return ""
        suggestions = [text.strip() for _, text in flat if text and text.strip()]
        if not suggestions:
            return EMPTY_SUGGESTION
        collapsed = await self._collapse({None: suggestions}, self._induce_budget())
        return collapsed.get(None, EMPTY_SUGGESTION)
