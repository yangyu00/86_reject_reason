"""流程编排：取数就绪 → 阶段一 → 立即回传 WA0233 → 阶段二 → 回传 WA0235。

与旧版最大的差别：阶段一超时不再抛异常终止全天，而是按已处理部分交付，
先回传 WA0233，再无条件进入阶段二（统计 / 建议 / 入库 / 回传 WA0235）。
任何一次回传失败都只记日志，后续阶段仍会继续并尝试补传。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

from ..models import PipelineResult
from ..settings import Settings
from .analyzer import DialogueAnalyzer
from .summarizer import BusinessSummarizer

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient
    from ..infra.mysql_repository import ResultRepository
    from ..infra.sftp_client import SftpGateway

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Pipeline:
    settings: Settings
    client: "ModelClient"
    sftp: "SftpGateway"
    repository: "ResultRepository"

    def prepare_input(self, date_str: str) -> bool:
        """同步方法：确认本地输入可用，必要时从 SFTP 拉取当天唯一待处理文件。"""
        local_path = self.settings.input_path(date_str)
        if local_path.exists() and local_path.stat().st_size > 0:
            logger.info("本地输入已就绪: %s", local_path)
            return True
        return self.sftp.fetch_daily(date_str)

    @staticmethod
    async def _safe(fn: Callable[[], object], label: str) -> bool:
        try:
            await asyncio.to_thread(fn)
            return True
        except Exception:
            logger.exception("%s 失败（不阻断后续阶段）", label)
            return False

    async def run(self, date_str: str) -> PipelineResult:
        self.settings.ensure_directories()
        logger.info("开始处理 %s", date_str)

        # 1) 阶段一：内含 20 小时硬截止，超时返回部分结果而非抛异常
        outcome = await DialogueAnalyzer(self.client, self.settings).run(date_str)

        # 2) 阶段一产物立即回传（用户明确要求：先生成 WA0233 并回传）
        detail_uploaded = await self._safe(
            lambda: self.sftp.upload_detail(date_str), "WA0233 回传"
        )

        # 3) 无条件进入阶段二；即使部分交付也按已处理明细统计
        txt_paths: list = []
        try:
            txt_paths = await BusinessSummarizer(
                self.client, self.settings, self.repository
            ).run(date_str, outcome.csv_path, outcome.business_types)
        except Exception:
            logger.exception("阶段二异常，仍尝试回传已生成的 WA0235 文件")

        # 4) 回传 WA0235；若 WA0233 之前没传成功，这里一起补传
        summary_uploaded = await self._safe(
            lambda: self.sftp.upload_summaries(
                date_str, include_detail=not detail_uploaded
            ),
            "WA0235 回传",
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
