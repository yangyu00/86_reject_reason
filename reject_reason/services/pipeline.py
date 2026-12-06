"""流程编排：取数就绪 → 阶段一 → 立即回传 WA0233 → 阶段二 → 回传 WA0235。

三条硬保证（本文件的核心职责）：

1. **每日必有产物**：无论阶段一抛异常、硬截止剩余 0 秒、输入为空，还是 LLM
   全部失败/全部返回不合规内容，都先由 ``_ensure_daily_outputs`` 补齐
   WA0233（0 行空文件）与至少一份 WA0235 占位汇总，再进入回传；
2. **抢占优先**：被下一触发点抢占时仍然不落盘、不回传，直接抛 ``TaskAborted``；
3. **指标不说谎**：回传函数拿不到任何文件时抛异常而不是返回 0，
   ``_safe`` 据此把它记成失败，并触发后续补传。

阶段二异常只记日志，不阻断回传；所有回传失败都只记日志并继续后续动作。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Callable

from ..abort import AbortSignal, TaskAborted, check_abort
from ..models import PipelineResult, Stage1Outcome
from ..settings import Settings
from .analyzer import DialogueAnalyzer
from .summarizer import (
    EMPTY_BUSINESS_TYPE,
    BusinessSummarizer,
)

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient
    from ..infra.sqlite_repository import ResultRepository
    from ..infra.sftp_client import SftpGateway

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Pipeline:
    settings: Settings
    client: "ModelClient"
    sftp: "SftpGateway"
    repository: "ResultRepository"

    def prepare_input(self, date_str: str, abort: AbortSignal | None = None) -> bool:
        """同步方法：确认本地输入可用，必要时从 SFTP 拉取当天唯一待处理文件。

        ``abort`` 非空时在被抢占后立刻抛 ``TaskAborted``，避免旧轮把文件或
        回传动作带进新一轮（--once 与离线测试传 None，行为不变）。
        """
        check_abort(abort)
        local_path = self.settings.input_path(date_str)
        if local_path.exists() and local_path.stat().st_size > 0:
            check_abort(abort)
            logger.info("本地输入已就绪: %s", local_path)
            return True
        # abort 为 None 时保持原签名调用，--once 与离线假客户端无需改动。
        ok = (
            self.sftp.fetch_daily(date_str, abort)
            if abort is not None
            else self.sftp.fetch_daily(date_str)
        )
        check_abort(abort)
        return ok

    @staticmethod
    async def _safe(
        fn: Callable[[], object], label: str, abort: AbortSignal | None = None
    ) -> bool:
        check_abort(abort)
        try:
            await asyncio.to_thread(fn)
            return True
        except TaskAborted:
            # 抢占不是「回传失败」，不能降级成 False 后继续阶段二。
            raise
        except Exception:
            logger.exception("%s 失败（不阻断后续阶段）", label)
            return False

    # ---- 当日兜底产物：保证「每天都有文件可回传」 ----
    def _free_stamp(self, date_str: str) -> str:
        """找一个当天尚未被占用的 HHMMSS，避免覆盖同日已生成的 WA0235。"""
        base = datetime.now()
        for offset in range(86400):
            stamp = (base + timedelta(seconds=offset)).strftime("%H%M%S")
            if not self.settings.txt_path(date_str, stamp).exists():
                return stamp
        raise RuntimeError("当天所有秒级文件名均被占用，无法生成占位 WA0235")

    def _ensure_detail_csv(self, date_str: str, outcome: Stage1Outcome) -> bool:
        """阶段一没有任何明细时，补一份 0 行 WA0233；返回是否补过。

        0 字节空文件对下游是合法输入（固定 8 列无表头 TSV，0 行），
        既保证「当日有文件可回传」，也不会伪造任何明细数据。
        """
        csv_path = outcome.csv_path
        if csv_path.exists():
            return False
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        csv_path.write_bytes(b"")
        logger.warning(
            "[%s] 阶段一未产出任何明细，生成 0 行 WA0233 保证当日回传不为空: %s",
            date_str, csv_path,
        )
        return True

    def _ensure_summary_txt(self, date_str: str) -> tuple[bool, list]:
        """当日没有任何 WA0235 时，补一份同构占位汇总；返回 (是否补过, 全部 txt)。

        占比块写「（当日无数据）」，建议块写明降级原因；业务类型标记为
        ``（当日无数据）``，**不写入 daily_rejection_summary**，避免污染查询库的业务白名单。
        """
        existing = sorted(
            path
            for path in self.settings.local_output_dir.glob(
                f"{self.settings.output_txt_prefix}"
                f"{self.settings.date_prefix(date_str)}*.txt"
            )
            if path.is_file()
        )
        if existing:
            return False, existing

        stamp = self._free_stamp(date_str)
        txt_path = self.settings.txt_path(date_str, stamp)
        txt_path.write_text(
            f"{self.settings.date_prefix(date_str)}\t{EMPTY_BUSINESS_TYPE}\t"
            f"{BusinessSummarizer.fallback_body()}",
            encoding="utf-8",
        )
        logger.warning(
            "[%s] 当日无可汇总明细 / 阶段二未产出，生成占位 WA0235: %s",
            date_str, txt_path,
        )
        return True, [txt_path]

    @staticmethod
    def _failed_outcome(date_str: str, csv_path) -> Stage1Outcome:
        """阶段一异常时构造「0 行」结果，让阶段二与回传仍能走完。"""
        return Stage1Outcome(
            csv_path=csv_path,
            total_rows=0,
            processed_rows=0,
            unprocessed_rows=0,
            partial=True,
            deadline_hit=False,
            duration_seconds=0.0,
            retry_rounds=0,
            business_types=frozenset(),
        )

    async def run(
        self,
        date_str: str,
        abort: AbortSignal | None = None,
        stage1_deadline_at: datetime | None = None,
    ) -> PipelineResult:
        check_abort(abort)
        self.settings.ensure_directories()
        logger.info("开始处理 %s", date_str)

        # 1) 阶段一：异常也降级为「0 行」，绝不因此让当天没有产物。
        stage1_error = ""
        try:
            outcome = await DialogueAnalyzer(
                self.client, self.settings, abort, stage1_deadline_at
            ).run(date_str)
        except TaskAborted:
            raise
        except Exception as exc:
            stage1_error = f"{type(exc).__name__}: {exc}"
            logger.exception("[%s] 阶段一异常，降级为 0 行并继续生成当日回传文件", date_str)
            outcome = self._failed_outcome(date_str, self.settings.csv_path(date_str))
        check_abort(abort)

        # 2) 回传前先保证 WA0233 存在（阶段一异常降级时这里是唯一来源）
        fallback_used = self._ensure_detail_csv(date_str, outcome)

        # 3) WA0233 立即回传
        detail_uploaded = await self._safe(
            lambda: (
                self.sftp.upload_detail(date_str, abort)
                if abort is not None
                else self.sftp.upload_detail(date_str)
            ),
            "WA0233 回传",
            abort,
        )
        check_abort(abort)

        # 4) 无条件进入阶段二；异常只记日志，不阻断回传
        txt_paths: list = []
        stage2_error = ""
        try:
            txt_paths = await BusinessSummarizer(
                self.client, self.settings, self.repository, abort
            ).run(date_str, outcome.csv_path, outcome.business_types)
        except TaskAborted:
            raise
        except Exception as exc:
            stage2_error = f"{type(exc).__name__}: {exc}"
            logger.exception("[%s] 阶段二异常，仍按兜底产物回传", date_str)
        check_abort(abort)

        # 5) 兜底：到这里还没被抢占，就必须保证本地有当日 WA0235 可回传
        used_summary_fallback, txt_paths = self._ensure_summary_txt(date_str)
        fallback_used = fallback_used or used_summary_fallback

        # 6) 回传 WA0235；WA0233 之前没传成功时一起补传
        include_detail = not detail_uploaded
        summary_uploaded = await self._safe(
            lambda: (
                self.sftp.upload_summaries(
                    date_str, include_detail=include_detail, abort=abort
                )
                if abort is not None
                else self.sftp.upload_summaries(
                    date_str, include_detail=include_detail
                )
            ),
            "WA0235 回传",
            abort,
        )

        metrics = {
            "total_rows": outcome.total_rows,
            "processed_rows": outcome.processed_rows,
            "unprocessed_rows": outcome.unprocessed_rows,
            "partial": outcome.partial,
            "deadline_hit": outcome.deadline_hit,
            "stage1_duration_seconds": round(outcome.duration_seconds, 2),
            "stage1_retry_rounds": outcome.retry_rounds,
            "summary_files": len(txt_paths),
            "detail_uploaded": detail_uploaded,
            "summary_uploaded": summary_uploaded,
            "fallback_outputs": fallback_used,
            "stage1_error": stage1_error,
            "stage2_error": stage2_error,
        }
        logger.info("%s 处理完成，指标: %s", date_str, metrics)
        if fallback_used:
            logger.warning(
                "[%s] 当日按兜底产物交付（明细 %d 条，阶段一异常=%s，阶段二异常=%s）；"
                "请人工核查模型与输入文件",
                date_str, outcome.processed_rows,
                stage1_error or "无", stage2_error or "无",
            )
        elif outcome.partial:
            logger.warning(
                "[%s] 阶段一部分交付：WA0233 含 %d/%d 条，未处理 %d 条（硬截止=%s）；"
                "阶段二已按已处理明细完成并回传",
                date_str, outcome.processed_rows, outcome.total_rows,
                outcome.unprocessed_rows, outcome.deadline_hit,
            )
        return PipelineResult(
            date_str=date_str,
            csv_path=outcome.csv_path,
            txt_paths=tuple(txt_paths),
            metrics=metrics,
        )
