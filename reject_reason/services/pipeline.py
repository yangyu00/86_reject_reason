"""流程编排：取数就绪 → 阶段一 → 立即回传 WA0233 → 阶段二 → 回传 WA0235。

阶段一按已处理部分交付，先回传 WA0233，再无条件进入阶段二（统计 / 建议 / 入库 / 回传 WA0235）。
任何一次回传失败都只记日志，后续阶段仍会继续并尝试补传。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Callable

from ..abort import AbortSignal, TaskAborted, check_abort
from ..models import PipelineResult
from ..settings import Settings
from .analyzer import DialogueAnalyzer
from .summarizer import BusinessSummarizer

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

    async def run(
        self,
        date_str: str,
        abort: AbortSignal | None = None,
        stage1_deadline_at: datetime | None = None,
    ) -> PipelineResult:
        check_abort(abort)
        self.settings.ensure_directories()
        logger.info("开始处理 %s", date_str)

        # 1) 阶段一：截止 = 下一个触发点 - 缓冲时间（绝对时刻），到点按已处理
        #    部分交付；调度层 18:00 抢占优先于它，会直接中断整轮。
        outcome = await DialogueAnalyzer(
            self.client, self.settings, abort, stage1_deadline_at
        ).run(date_str)
        check_abort(abort)

        # 2) 阶段一产物立即回传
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

        # 3) 无条件进入阶段二；即使部分交付也按已处理明细统计
        txt_paths: list = []
        try:
            txt_paths = await BusinessSummarizer(
                self.client, self.settings, self.repository, abort
            ).run(date_str, outcome.csv_path, outcome.business_types)
        except TaskAborted:
            raise
        except Exception:
            logger.exception("阶段二异常，仍尝试回传已生成的 WA0235 文件")
        check_abort(abort)

        # 4) 回传 WA0235；若 WA0233 之前没传成功，这里一起补传
        summary_uploaded = await self._safe(
            lambda: (
                self.sftp.upload_summaries(
                    date_str, include_detail=not detail_uploaded, abort=abort
                )
                if abort is not None
                else self.sftp.upload_summaries(
                    date_str, include_detail=not detail_uploaded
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
        }
        logger.info("%s 处理完成，指标: %s", date_str, metrics)
        if outcome.partial:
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
