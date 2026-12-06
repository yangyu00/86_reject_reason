"""阶段一：单条对话分析 → WA0233。

1. 每条记录**只调一次模型**：提示词直接要求标准标签序号 + 分析过程，标签对齐
   下沉为本地纯函数；
2. 缓冲时间倒推的绝对截止（无调度上下文时为 (24 − 缓冲) 小时固定上限）：到点即停止消费新行，把已落盘的结果物化 WA0233 并**正常返回**，
   由 Pipeline 立即回传并继续阶段二；
3. 结果不常驻内存：SQLite checkpoint 边处理边落盘，物化时按 row_no 流式输出；
4. 输入文件**完整解析一遍**：扫描时同时计数、缓存待处理行、产出工作项；
   失败补跑从 checkpoint 缓存取原始记录，不再回头重读输入；
5. 失败只做有限轮补跑，剩余行留在 checkpoint 供同日重跑，绝不阻塞当日交付。
"""

from __future__ import annotations

import asyncio
import csv
import logging
import time
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Iterable, Iterator, Sequence

from ..abort import AbortSignal, check_abort
from ..models import (
    AnalysisResult,
    DialogueRecord,
    INPUT_COLUMNS,
    NULL_TOKENS,
    Stage1Outcome,
)
from ..prompts import REJECTION_REASON_PROMPT, align_label, to_label_index
from ..settings import Settings
from ..utils.text import batched, mask_phone_numbers, parse_model_json
from .checkpoint import Stage1Checkpoint
from .token_budget import batch_budget, pack_by_budget, request_budget

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient

logger = logging.getLogger(__name__)

INPUT_COLUMN_COUNT = len(INPUT_COLUMNS)

# 补跑时单次从 checkpoint 缓存取回的行数上限：远低于 SQLite 变量上限，
# 且让「10 万条全失败」场景的内存峰值恒定在几百条记录。
_RETRY_CACHE_BATCH = 400


@dataclass
class StageDeadline:
    """阶段一单调时钟硬截止。"""

    timeout: float
    started: float = field(default_factory=time.monotonic)

    def remaining(self) -> float:
        return max(0.0, self.timeout - (time.monotonic() - self.started))

    def expired(self) -> bool:
        return self.remaining() <= 0


@dataclass
class _ScanState:
    """扫描进度：用于判断是否读到了文件末尾（决定 total 是否需要补算）。"""

    total: int = 0
    exhausted: bool = False


@dataclass(frozen=True)
class _ModelOutcome:
    ok: bool
    text: str = ""
    error: str = ""


@dataclass
class _WorkItem:
    row_no: int
    record: DialogueRecord


def normalize_input_row(row: Sequence[str]) -> DialogueRecord:
    """单行无表头 TSV → 规范记录；列数校验与空值归一化的唯一入口。"""
    if len(row) != INPUT_COLUMN_COUNT:
        raise ValueError(
            f"输入文件列数异常：期望 {INPUT_COLUMN_COUNT} 列，实际 {len(row)} 列；"
            "请核对 inbox 下的输入文件"
        )
    phone, user_text, seat_text, business_type, date_value, strategy_id = (
        "" if value in NULL_TOKENS else value for value in row
    )
    return DialogueRecord(
        phone=phone,
        user_text=user_text,
        seat_text=seat_text,
        business_type=business_type.strip(),
        date_value=date_value,
        strategy_id=strategy_id,
    )


def iter_input_records(path: Path) -> Iterator[DialogueRecord]:
    """逐行流式读取无表头 TSV，内存只保留当前行。"""
    with path.open("r", encoding="utf-8", newline="") as file:
        for row in csv.reader(file, delimiter="\t"):
            if row:
                yield normalize_input_row(row)


def _count_input_rows(path: Path) -> int:
    """只数记录数（不构造 DialogueRecord）。

    仅在阶段一被硬截止提前中断、扫描生成器没读到末尾时调用，用来补准 total；
    正常跑完时不读第二遍。走 csv.reader 而不是按物理行数，保证字段内含换行时
    仍然对齐记录数。
    """
    with path.open("r", encoding="utf-8", newline="") as file:
        return sum(1 for row in csv.reader(file, delimiter="\t") if row)


def _valid_single(text: str) -> bool:
    """模型返回必须含可解析的标签序号 / 自由文本原因 / 分析过程之一。"""
    parsed = parse_model_json(text)
    return bool(
        parsed.get("label_idx") is not None
        or parsed.get("reject_reason")
        or parsed.get("analytical_process")
    )


@dataclass(frozen=True)
class DialogueAnalyzer:
    client: "ModelClient"
    settings: Settings
    # 调度层抢占信号；None 表示 --once / 离线测试，行为不变。
    abort: AbortSignal | None = None
    # 调度层算出的「下一个触发点 - 缓冲时间」绝对时刻；None 表示无调度上下文。
    stage1_deadline_at: datetime | None = None

    # ---- 截止计算 ----
    def _deadline_seconds(self) -> float:
        """优先级：演练秒级覆盖 > 调度层绝对截止时刻 > --once 固定上限。

        缓冲语义的关键：调度模式按「下一个触发点 − 缓冲时间」的绝对时刻换算剩余秒数；
        重启 / 补跑 / 跨日都对齐到同一个绝对时刻。
        """
        if self.settings.stage1_deadline_seconds > 0:
            return self.settings.stage1_deadline_seconds
        if self.stage1_deadline_at is not None:
            return max(0.0, (self.stage1_deadline_at - datetime.now()).total_seconds())
        return self.settings.stage1_limit_seconds()

    # ---- 预算与渲染 ----
    def _max_item_chars(self) -> int:
        """两段对话各占一半预算，合计不超过 min(context_window, max_input_tokens)。"""
        budget = request_budget(self.settings.model, REJECTION_REASON_PROMPT)
        return max(64, int(budget.max_content_chars() * 0.85 / 2))

    @staticmethod
    def _clip(text: str, limit: int) -> str:
        return text if limit <= 0 or len(text) <= limit else text[:limit]

    def _render(self, item: _WorkItem) -> str:
        limit = self._max_item_chars()
        return REJECTION_REASON_PROMPT.render(
            seat_text=self._clip(item.record.seat_text, limit),
            user_text=self._clip(item.record.user_text, limit),
        )

    def _batches(self, items: Iterable[_WorkItem], chunk_size: int) -> Iterator[list[_WorkItem]]:
        max_items = self.settings.max_items(chunk_size)
        if not self.settings.dynamic_chunking:
            yield from batched(iter(items), chunk_size or max_items or 12)
            return
        budget = replace(batch_budget(self.settings.model), max_items=max_items)
        estimate = lambda item: REJECTION_REASON_PROMPT.system + self._render(item)
        yield from pack_by_budget(items, render=estimate, budget=budget)

    # ---- 输入扫描：一遍完成计数 / 缓存 / 产出 ----
    @staticmethod
    def _scan_input(
        path: Path,
        done_nos: set[int],
        checkpoint: Stage1Checkpoint,
        state: _ScanState,
    ) -> Iterator[_WorkItem]:
        """唯一一次完整解析输入文件。

        逐行累计 total；未完成行顺手缓存进 checkpoint（供补跑复用），再惰性产出。
        生成器没被消费到末尾时，由调用方显式 ``flush_input()`` 提交剩余缓存。
        """
        try:
            for row_no, record in enumerate(iter_input_records(path)):
                state.total += 1
                if row_no in done_nos:
                    continue
                checkpoint.cache_input(row_no, record)
                yield _WorkItem(row_no, record)
            state.exhausted = True
        finally:
            checkpoint.flush_input()

    # ---- 单条调用（受硬截止约束） ----
    async def _call_one(self, content: str, validate: Callable[[str], bool]) -> _ModelOutcome:
        result = await self.client.complete_checked(
            REJECTION_REASON_PROMPT, content, validate=validate
        )
        return _ModelOutcome(bool(result.ok), result.text, result.error)

    async def _analyse_one(
        self, item: _WorkItem, deadline: StageDeadline
    ) -> tuple[int, tuple | None, str]:
        remaining = deadline.remaining()
        if remaining <= 0:
            return item.row_no, None, "deadline"
        timeout = max(0.001, min(remaining, self.settings.model.timeout_seconds + 5.0))
        try:
            outcome = await asyncio.wait_for(
                self._call_one(self._render(item), _valid_single), timeout=timeout
            )
        except asyncio.TimeoutError:
            return item.row_no, None, "deadline"
        except Exception as exc:  # 单条异常不影响同批其它行
            return item.row_no, None, str(exc)
        if not outcome.ok:
            return item.row_no, None, outcome.error or "model_failed"

        parsed = parse_model_json(outcome.text)
        reason = align_label(
            str(parsed.get("reject_reason") or ""),
            to_label_index(parsed.get("label_idx")),
        )
        process = str(parsed.get("analytical_process") or "")
        record = item.record
        row = AnalysisResult(
            phone=record.phone,
            user_dialogue=mask_phone_numbers(record.user_text),
            seat_dialogue=mask_phone_numbers(record.seat_text),
            analytical_process=process,
            reject_reason=reason,
            business_type=record.business_type,
            date_value=record.date_value,
            strategy_id=record.strategy_id,
        ).as_row()
        return item.row_no, row, ""

    async def _process_batch(
        self, items: list[_WorkItem], deadline: StageDeadline
    ) -> tuple[dict[int, tuple], dict[int, str]]:
        outcomes = await asyncio.gather(
            *(self._analyse_one(item, deadline) for item in items)
        )
        done: dict[int, tuple] = {}
        failed: dict[int, str] = {}
        for row_no, row, error in outcomes:
            if row is not None:
                done[row_no] = row
            else:
                failed[row_no] = error
        return done, failed

    # ---- 主轮 / 补跑 ----
    async def _main_round(
        self,
        scan: Iterable[_WorkItem],
        checkpoint: Stage1Checkpoint,
        deadline: StageDeadline,
    ) -> bool:
        """消费输入流；返回 True 表示因硬截止提前收束。"""
        for batch in self._batches(scan, self.settings.dialogue_chunk_size):
            check_abort(self.abort)
            if deadline.expired():
                return True
            done, failed = await self._process_batch(batch, deadline)
            checkpoint.mark_batch(done, failed)
            if deadline.expired():
                return True
        return False

    async def _retry_rounds(
        self,
        checkpoint: Stage1Checkpoint,
        deadline: StageDeadline,
    ) -> tuple[int, bool]:
        """有限轮补跑；原始记录从 checkpoint 缓存取，不再解析输入文件。"""
        settings = self.settings
        retry_rounds = 0
        for _ in range(settings.stage1_retry_rounds):
            check_abort(self.abort)
            if deadline.expired():
                return retry_rounds, True
            failed_nos = checkpoint.failed_row_nos(
                max_attempts=settings.stage1_retry_rounds + 1
            )
            if not failed_nos:
                break
            wait = min(
                settings.stage1_retry_interval_seconds * (2 ** retry_rounds),
                deadline.remaining(),
            )
            if wait <= 0:
                return retry_rounds, True
            await asyncio.sleep(wait)
            retry_rounds += 1
            # 失败行可能多达十万级：按批从 checkpoint 取回并立即消费，
            # 既不触发 SQLite「too many SQL variables」，也不把全量记录堆进内存。
            for offset in range(0, len(failed_nos), _RETRY_CACHE_BATCH):
                chunk = failed_nos[offset : offset + _RETRY_CACHE_BATCH]
                records = checkpoint.cached_input_rows(set(chunk))
                items = [
                    _WorkItem(row_no, records[row_no])
                    for row_no in chunk
                    if row_no in records
                ]
                for batch in self._batches(iter(items), settings.dialogue_chunk_size):
                    check_abort(self.abort)
                    if deadline.expired():
                        return retry_rounds, True
                    done, failed = await self._process_batch(batch, deadline)
                    checkpoint.mark_batch(done, failed)
            logger.info(
                "失败补跑第 %d 轮结束，剩余处理时间 %.0fs",
                retry_rounds, deadline.remaining(),
            )
            if deadline.expired():
                return retry_rounds, True
        return retry_rounds, False

    # ---- 收尾与交付 ----
    def _finish(
        self,
        date_str: str,
        csv_path: Path,
        checkpoint: Stage1Checkpoint,
        total: int,
        deadline_hit: bool,
        deadline_seconds: float,
        started: float,
        retry_rounds: int,
    ) -> Stage1Outcome:
        check_abort(self.abort)
        processed, business_types = checkpoint.materialize(csv_path)
        unprocessed = max(0, total - processed)
        duration = time.monotonic() - started
        absolute = (
            self.stage1_deadline_at.strftime("%Y-%m-%d %H:%M:%S")
            if self.stage1_deadline_at is not None
            else "演练/--once"
        )
        if deadline_hit:
            logger.error(
                "[%s] 阶段一单条处理已到截止（本轮上限 %.1f 秒 / %.2f 小时，"
                "绝对截止=%s）：已处理 %d/%d 条，"
                "终止单条处理；按已处理部分生成 WA0233 并继续阶段二",
                date_str, deadline_seconds, deadline_seconds / 3600,
                absolute, processed, total,
            )
        elif unprocessed:
            logger.warning(
                "[%s] 阶段一仍有 %d/%d 条未完成（模型失败），按已处理部分交付；"
                "未完成行保留在 checkpoint 供同日重跑",
                date_str, unprocessed, total,
            )
        else:
            logger.info("[%s] 阶段一完成：%d 条明细，耗时 %.1fs", date_str, processed, duration)
        return Stage1Outcome(
            csv_path=csv_path,
            total_rows=total,
            processed_rows=processed,
            unprocessed_rows=unprocessed,
            partial=unprocessed > 0,
            deadline_hit=deadline_hit,
            duration_seconds=duration,
            retry_rounds=retry_rounds,
            business_types=frozenset(business_types),
        )

    # ---- 主流程编排 ----
    async def run(self, date_str: str) -> Stage1Outcome:
        settings = self.settings
        check_abort(self.abort)
        settings.ensure_directories()
        started = time.monotonic()
        deadline_seconds = self._deadline_seconds()
        deadline = StageDeadline(deadline_seconds)
        input_path = settings.input_path(date_str)
        csv_path = settings.csv_path(date_str)
        checkpoint = Stage1Checkpoint(settings.checkpoint_path(date_str))
        try:
            done_nos = checkpoint.done_row_nos()
            logger.info(
                "阶段一启动: %s，checkpoint 已完成 %d 条，"
                "单条处理剩余 %.2f 小时（绝对截止=%s，缓冲=%.2fh）",
                input_path, len(done_nos), deadline_seconds / 3600,
                self.stage1_deadline_at.strftime("%Y-%m-%d %H:%M:%S")
                if self.stage1_deadline_at is not None else "无调度上下文",
                settings.stage1_buffer_hours,
            )

            state = _ScanState()
            scan = self._scan_input(input_path, done_nos, checkpoint, state)
            hit_main = await self._main_round(scan, checkpoint, deadline)
            checkpoint.flush_input()

            # 生成器读到了末尾 → total 由这一遍扫描直接得出；
            # 被硬截止中途掐断 → 补一次「只数记录」的轻量读取，保证指标准确。
            total = state.total if state.exhausted else _count_input_rows(input_path)
            logger.info(
                "输入扫描完成: 共 %d 条，已完成 %d 条（完整解析 %s）",
                total, len(done_nos), "一遍" if state.exhausted else "截断后补算",
            )

            retry_rounds, hit_retry = await self._retry_rounds(checkpoint, deadline)
            deadline_hit = hit_main or hit_retry or deadline.expired()
            return self._finish(
                date_str, csv_path, checkpoint, total, deadline_hit,
                deadline_seconds, started, retry_rounds,
            )
        finally:
            checkpoint.close()
