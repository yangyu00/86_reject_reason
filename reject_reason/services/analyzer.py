"""阶段一：单条对话分析 → WA0233。

重构要点（直击「10 万条 / 20 小时」场景）：
1. 每条记录**只调一次模型**：提示词直接要求标准标签序号 + 分析过程，标签对齐
   下沉为本地纯函数，吞吐约为旧版两阶段调用的两倍、TPM 消耗减半；
2. 20 小时硬截止：到点即停止消费新行，把已落盘的结果物化 WA0233 并**正常返回**，
   由 Pipeline 立即回传并继续阶段二（旧版是抛异常、不回传、等下轮续跑，语义相反）；
3. 结果不常驻内存：SQLite checkpoint 边处理边落盘，物化时按 row_no 流式输出；
4. 失败只做有限轮补跑，剩余行留在 checkpoint 供同日重跑，绝不阻塞当日交付。
"""

from __future__ import annotations

import asyncio
import csv
import logging
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Iterable, Iterator, Sequence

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


@dataclass
class StageDeadline:
    """阶段一单调时钟硬截止。"""

    timeout: float
    started: float = field(default_factory=time.monotonic)

    def remaining(self) -> float:
        return max(0.0, self.timeout - (time.monotonic() - self.started))

    def expired(self) -> bool:
        return self.remaining() <= 0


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

    # ---- 预算与渲染 ----
    def _max_item_chars(self) -> int:
        budget = request_budget(self.settings.model, REJECTION_REASON_PROMPT)
        return max(64, int(budget.usable / max(self.settings.model.tokens_per_char, 0.01) * 0.85))

    @staticmethod
    def _clip(text: str, limit: int) -> str:
        return text if limit <= 0 or len(text) <= limit else text[:limit]

    def _render(self, item: _WorkItem) -> str:
        limit = self._max_item_chars()
        return REJECTION_REASON_PROMPT.render(
            seat_text=self._clip(item.record.seat_text, limit),
            user_text=self._clip(item.record.user_text, limit),
        )

    def _batches(self, items: Iterable[_WorkItem], legacy_size: int) -> Iterator[list[_WorkItem]]:
        max_items = self.settings.max_items(legacy_size)
        if not self.settings.dynamic_chunking:
            yield from batched(iter(items), legacy_size or max_items or 12)
            return
        budget = replace(batch_budget(self.settings.model), max_items=max_items)
        estimate = lambda item: REJECTION_REASON_PROMPT.system + self._render(item)
        yield from pack_by_budget(items, render=estimate, budget=budget)

    # ---- 单条调用（受硬截止约束） ----
    async def _call_one(self, content: str, validate: Callable[[str], bool]) -> _ModelOutcome:
        checked = getattr(self.client, "complete_checked", None)
        if checked is not None:
            result = await checked(REJECTION_REASON_PROMPT, content, validate=validate)
            return _ModelOutcome(bool(result.ok), getattr(result, "text", ""), getattr(result, "error", ""))
        # 兼容只实现 batch() 的轻量客户端（离线测试常用）
        texts = await self.client.batch(REJECTION_REASON_PROMPT, [content])
        text = texts[0] if texts else ""
        ok = bool(text.strip()) and validate(text)
        return _ModelOutcome(ok, text, "" if ok else "模型返回空内容或格式不合规")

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

    # ---- 输入读取 ----
    @staticmethod
    def _pending(path: Path, done_nos: set[int]) -> Iterator[_WorkItem]:
        for row_no, record in enumerate(iter_input_records(path)):
            if row_no in done_nos:
                continue
            yield _WorkItem(row_no, record)

    @staticmethod
    def _records_for(path: Path, wanted: set[int]) -> dict[int, DialogueRecord]:
        """只把补跑需要的行读进内存，避免 10 万条全量驻留。"""
        if not wanted:
            return {}
        found: dict[int, DialogueRecord] = {}
        for row_no, record in enumerate(iter_input_records(path)):
            if row_no in wanted:
                found[row_no] = record
                if len(found) == len(wanted):
                    break
        return found

    # ---- 主流程 ----
    async def run(self, date_str: str) -> Stage1Outcome:
        settings = self.settings
        settings.ensure_directories()
        started = time.monotonic()
        deadline = StageDeadline(settings.stage1_limit_seconds())
        input_path = settings.input_path(date_str)
        csv_path = settings.csv_path(date_str)
        checkpoint = Stage1Checkpoint(settings.checkpoint_path(date_str))
        try:
            total = sum(1 for _ in iter_input_records(input_path))
            done_nos = checkpoint.done_row_nos()
            logger.info(
                "阶段一启动: %s，共 %d 条，checkpoint 已完成 %d 条，硬截止 %.2f 小时",
                input_path, total, len(done_nos), settings.stage1_limit_seconds() / 3600,
            )

            deadline_hit = False
            retry_rounds = 0

            # 主轮：到点即停，不再消费新行
            for batch in self._batches(
                self._pending(input_path, done_nos), settings.dialogue_chunk_size
            ):
                if deadline.expired():
                    deadline_hit = True
                    break
                done, failed = await self._process_batch(batch, deadline)
                checkpoint.mark_done(done)
                checkpoint.mark_failed(failed)
                if deadline.expired():
                    deadline_hit = True
                    break

            # 有限补跑：同样受硬截止约束，不再无限循环
            for _ in range(settings.stage1_retry_rounds):
                if deadline.expired():
                    deadline_hit = True
                    break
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
                    deadline_hit = True
                    break
                await asyncio.sleep(wait)
                retry_rounds += 1
                records = self._records_for(input_path, set(failed_nos))
                items = [
                    _WorkItem(row_no, records[row_no])
                    for row_no in failed_nos
                    if row_no in records
                ]
                for batch in self._batches(iter(items), settings.dialogue_chunk_size):
                    if deadline.expired():
                        deadline_hit = True
                        break
                    done, failed = await self._process_batch(batch, deadline)
                    checkpoint.mark_done(done)
                    checkpoint.mark_failed(failed)
                logger.info(
                    "失败补跑第 %d 轮结束，剩余处理时间 %.0fs",
                    retry_rounds, deadline.remaining(),
                )
                if deadline.expired():
                    deadline_hit = True
                    break

            if deadline.expired():
                deadline_hit = True

            # 无论完整还是部分，都按 checkpoint 中已完成的行物化 WA0233
            processed, business_types = checkpoint.materialize(csv_path)
            unprocessed = max(0, total - processed)
            duration = time.monotonic() - started

            if deadline_hit:
                logger.error(
                    "[%s] 阶段一达到硬截止（上限 %.1f 秒 / %.2f 小时）：已处理 %d/%d 条，"
                    "终止单条处理；按已处理部分生成 WA0233 并继续阶段二",
                    date_str, settings.stage1_limit_seconds(),
                    settings.stage1_limit_seconds() / 3600, processed, total,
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
        finally:
            checkpoint.close()
