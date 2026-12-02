"""阶段一：动态预算分批 → 两阶段识别 → 失败重试/失败文件补跑 → 按序落盘 WA0233。

优化要点：
1. 单个输入文件有硬处理时限（含所有补跑），超时保留状态待下轮续跑；
2. 模型失败统一重试，重试耗尽写入失败文件，在时限内不断补跑直到清空；
3. 跨轮次续跑：进度文件保存已成功行，只重跑失败行，不重复调模型；
4. 分批不再按固定条数，按 token 预算贪心装桶；
5. 成功/失败结果按 row_no 排序物化明细，保持与输入逐行对应、无表头。
"""

from __future__ import annotations

import asyncio
import csv
import logging
import os
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Iterable, Iterator, Sequence

from ..models import (
    AnalysisResult,
    AnalyzerOutcome,
    DialogueRecord,
    INPUT_COLUMNS,
    NULL_TOKENS,
)
from ..prompts import LABELS, LABEL_RETARGET_PROMPT, REJECTION_REASON_PROMPT
from ..settings import Settings
from ..utils.text import batched, mask_phone_numbers, parse_model_json
from .failure_queue import STAGE_REASON, STAGE_RETARGET, FailureItem, FailureQueue
from .progress import ProgressStore
from .token_budget import batch_budget, pack_by_budget, request_budget

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient

logger = logging.getLogger(__name__)

DEFAULT_REASON = "短秒挂机"

# 上游标准固定为 F0917 的 6 列形态，列顺序见 INPUT_COLUMNS；列数不符即报错。
INPUT_COLUMN_COUNT = len(INPUT_COLUMNS)


class ProcessingDeadlineExceeded(RuntimeError):
    """单个文件超过最大处理时间。"""


class IncompleteProcessing(RuntimeError):
    """当日明细不完整，禁止回传。"""


@dataclass
class Deadline:
    timeout: float
    started: float = field(default_factory=time.monotonic)

    def remaining(self) -> float:
        return max(0.0, self.timeout - (time.monotonic() - self.started))

    def ensure(self) -> None:
        if self.remaining() <= 0:
            raise ProcessingDeadlineExceeded(f"超过单文件最大处理时间 {self.timeout:.1f}s")


def normalize_input_row(row: Sequence[str]) -> DialogueRecord:
    """单行无表头 TSV → 规范记录；列数校验与空值归一化的唯一入口。"""
    if len(row) != INPUT_COLUMN_COUNT:
        raise ValueError(
            f"输入文件列数异常：期望 {INPUT_COLUMN_COUNT} 列，实际 {len(row)} 列；"
            "请核对 avl_origin 下的输入文件"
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


def iter_input_batches(path: Path, chunk_size: int) -> Iterator[list[DialogueRecord]]:
    """流式读取无表头 TSV，按固定 chunk_size 产出记录批次（兼容旧调用/测试）。"""
    with path.open("r", encoding="utf-8", newline="") as file:
        rows = (row for row in csv.reader(file, delimiter="\t") if row)
        for batch in batched(rows, chunk_size):
            yield [normalize_input_row(row) for row in batch]


@dataclass
class _WorkItem:
    row_no: int
    record: DialogueRecord
    stage: str = STAGE_REASON
    reject_reason: str = ""
    analytical_process: str = ""


class _LegacyResult:
    """兼容只实现 batch() 的旧客户端（含离线测试假客户端）。"""

    def __init__(self, text: str, validate: Callable[[str], bool] | None) -> None:
        self.text = text or ""
        self.error = ""
        ok = bool(self.text.strip()) and (validate(self.text) if validate else True)
        if not ok:
            self.error = "模型返回空内容或格式不合规"
        self.ok = ok


def _has_reason(text: str) -> bool:
    return bool(parse_model_json(text).get("reject_reason"))


def _has_label(text: str) -> bool:
    parsed = parse_model_json(text)
    try:
        number = int(parsed.get("label_idx"))
    except (TypeError, ValueError):
        return False
    return 1 <= number <= len(LABELS)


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

    def _render_reason(self, item: _WorkItem) -> str:
        limit = self._max_item_chars()
        return REJECTION_REASON_PROMPT.render(
            seat_text=self._clip(item.record.seat_text, limit),
            user_text=self._clip(item.record.user_text, limit),
        )

    def _batches(
        self,
        items: Iterable[_WorkItem],
        prompt,
        render: Callable[[_WorkItem], str],
        legacy_size: int,
    ) -> Iterator[list[_WorkItem]]:
        max_items = self.settings.max_items(legacy_size)
        if not self.settings.dynamic_chunking:
            yield from batched(iter(items), legacy_size or max_items or 12)
            return
        budget = replace(batch_budget(self.settings.model), max_items=max_items)
        # 估算文本带上 system，贴近 ModelClient.estimate_tokens 的口径
        estimate = lambda item: prompt.system + render(item)
        yield from pack_by_budget(items, render=estimate, budget=budget)

    # ---- 模型调用（兼容旧客户端 + 硬时限） ----
    async def _batch_checked(
        self,
        prompt,
        contents: Sequence[str],
        validate: Callable[[str], bool] | None,
        deadline: Deadline,
    ):
        remaining = deadline.remaining()
        if remaining <= 0:
            raise ProcessingDeadlineExceeded("单文件处理时限已到")
        checked = getattr(self.client, "batch_checked", None)
        try:
            if checked is not None:
                return await asyncio.wait_for(
                    checked(prompt, contents, validate=validate), timeout=remaining
                )
            raws = await asyncio.wait_for(self.client.batch(prompt, contents), timeout=remaining)
            return [_LegacyResult(text, validate) for text in raws]
        except asyncio.TimeoutError as exc:
            raise ProcessingDeadlineExceeded("模型调用超过单文件最大处理时间") from exc

    async def _process_batch(
        self, items: list[_WorkItem], deadline: Deadline
    ) -> tuple[dict[int, tuple[str, ...]], list[FailureItem]]:
        rows: dict[int, tuple[str, ...]] = {}
        failures: list[FailureItem] = []

        need_reason = [item for item in items if item.stage == STAGE_REASON]
        if need_reason:
            contents = [self._render_reason(item) for item in need_reason]
            results = await self._batch_checked(
                REJECTION_REASON_PROMPT, contents, _has_reason, deadline
            )
            for item, result in zip(need_reason, results):
                if not result.ok:
                    failures.append(
                        FailureItem.from_record(
                            item.row_no, item.record,
                            stage=STAGE_REASON, last_error=result.error,
                        )
                    )
                    continue
                parsed = parse_model_json(result.text)
                item.reject_reason = str(parsed.get("reject_reason") or DEFAULT_REASON)
                item.analytical_process = str(parsed.get("analytical_process") or "")
                item.stage = STAGE_RETARGET

        retargets = [item for item in items if item.stage == STAGE_RETARGET]
        if retargets:
            labels_text = "\n".join(
                f"{index + 1}. {label}" for index, label in enumerate(LABELS)
            )
            contents = [
                LABEL_RETARGET_PROMPT.render(
                    output_labels=labels_text, input_label=item.reject_reason
                )
                for item in retargets
            ]
            results = await self._batch_checked(
                LABEL_RETARGET_PROMPT, contents, _has_label, deadline
            )
            for item, result in zip(retargets, results):
                if not result.ok:
                    failures.append(
                        FailureItem.from_record(
                            item.row_no, item.record,
                            stage=STAGE_RETARGET,
                            reject_reason=item.reject_reason,
                            analytical_process=item.analytical_process,
                            last_error=result.error,
                        )
                    )
                    continue
                try:
                    number = int(parse_model_json(result.text).get("label_idx"))
                except (TypeError, ValueError):
                    number = 0
                reason = (
                    LABELS[number - 1]
                    if 1 <= number <= len(LABELS)
                    else item.reject_reason
                )
                record = item.record
                rows[item.row_no] = AnalysisResult(
                    phone=record.phone,
                    user_dialogue=mask_phone_numbers(record.user_text),
                    seat_dialogue=mask_phone_numbers(record.seat_text),
                    analytical_process=item.analytical_process,
                    reject_reason=reason,
                    business_type=record.business_type,
                    date_value=record.date_value,
                    strategy_id=record.strategy_id,
                ).as_row()
        return rows, failures

    # ---- 失败文件补跑 ----
    @staticmethod
    def _to_work(item: FailureItem) -> _WorkItem:
        return _WorkItem(
            row_no=item.row_no,
            record=item.dialogue_record(),
            stage=item.stage,
            reject_reason=item.reject_reason,
            analytical_process=item.analytical_process,
        )

    async def _drain(
        self,
        failures: dict[int, FailureItem],
        queue: FailureQueue,
        progress: ProgressStore,
        done: dict[int, tuple[str, ...]],
        deadline: Deadline,
        counter: list[int],
    ) -> None:
        settings = self.settings
        interval = settings.failure_retry_interval_seconds
        while failures:
            deadline.ensure()
            await asyncio.sleep(min(interval, deadline.remaining()))
            deadline.ensure()
            counter[0] += 1
            items = [self._to_work(item) for item in failures.values()]
            new_rows: dict[int, tuple[str, ...]] = {}
            still: dict[int, FailureItem] = {}
            for batch in self._batches(
                iter(items), REJECTION_REASON_PROMPT,
                self._render_reason, settings.dialogue_chunk_size,
            ):
                deadline.ensure()
                rows, fails = await self._process_batch(batch, deadline)
                new_rows.update(rows)
                for failure in fails:
                    still[failure.row_no] = failure

            done.update(new_rows)
            progress.append(new_rows)
            for row_no in new_rows:
                failures.pop(row_no, None)
            for failure in still.values():
                previous = failures.get(failure.row_no)
                failure.attempts = (previous.attempts if previous else 0) + 1
                failures[failure.row_no] = failure
            queue.save(failures.values())
            logger.info(
                "失败补跑第 %d 轮：成功 %d 条，剩余 %d 条，剩余处理时间 %.0fs",
                counter[0], len(new_rows), len(failures), deadline.remaining(),
            )
            interval = min(interval * 2, settings.failure_retry_max_interval_seconds)

    # ---- 主流程 ----
    async def run(self, date_str: str) -> AnalyzerOutcome:
        settings = self.settings
        settings.ensure_directories()
        started = time.monotonic()
        deadline = Deadline(settings.max_file_process_seconds)
        csv_path = settings.csv_path(date_str)
        input_path = settings.input_path(date_str)
        progress = ProgressStore(settings.progress_path(date_str))
        queue = FailureQueue(settings.failure_path(date_str))

        done = progress.load()
        failures = queue.load()
        business_types: set[str] = set()
        retried = [0]
        logger.info(
            "开始单条对话分析: %s（已完成 %d 行，待补跑 %d 行，单文件上限 %.0fs）",
            input_path, len(done), len(failures), settings.max_file_process_seconds,
        )

        def pending_items() -> Iterator[_WorkItem]:
            for row_no, record in enumerate(iter_input_records(input_path)):
                business_types.add(record.business_type)
                if row_no in done or row_no in failures:
                    continue
                yield _WorkItem(row_no, record)

        try:
            for batch in self._batches(
                pending_items(), REJECTION_REASON_PROMPT,
                self._render_reason, settings.dialogue_chunk_size,
            ):
                deadline.ensure()
                rows, fails = await self._process_batch(batch, deadline)
                done.update(rows)
                progress.append(rows)
                for failure in fails:
                    failures[failure.row_no] = failure
                queue.save(failures.values())

            if failures:
                await self._drain(failures, queue, progress, done, deadline, retried)
        except ProcessingDeadlineExceeded:
            queue.save(failures.values())
            logger.error(
                "[%s] 超过单文件最大处理时间 %.1fs，失败文件 %s 已保留，待下轮续跑",
                date_str, settings.max_file_process_seconds, queue.path,
            )
            raise

        # 失败队列已清空 → 按输入顺序物化最终明细（原子替换，不产生半成品）
        if not done:
            csv_path.unlink(missing_ok=True)
            logger.info("[%s] 当日无记录，不生成明细文件", date_str)
        else:
            tmp = csv_path.with_name(csv_path.name + ".tmp")
            with tmp.open("w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file, delimiter="\t", lineterminator="\n")
                for row_no in sorted(done):
                    writer.writerow(done[row_no])
            os.replace(tmp, csv_path)

        progress.clear()
        queue.save([])
        duration = time.monotonic() - started
        logger.info(
            "单条对话分析完毕：%d 行明细，%d 种业务类型，补跑 %d 轮，耗时 %.1fs",
            len(done), len(business_types), retried[0], duration,
        )
        return AnalyzerOutcome(
            csv_path=csv_path,
            business_types=frozenset(business_types),
            failed_count=0,
            retried_count=retried[0],
            duration_seconds=duration,
            incomplete=False,
        )
