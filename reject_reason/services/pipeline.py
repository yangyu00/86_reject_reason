"""流程编排：取数就绪 → 阶段一 → 阶段二 → 回传。"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..models import PipelineResult
from ..settings import Settings
from .analyzer import DialogueAnalyzer, IncompleteProcessing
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
        """同步方法：确认本地输入可用，必要时从 SFTP 拉取。"""
        local_path = self.settings.input_path(date_str)
        if local_path.exists() and local_path.stat().st_size > 0:
            logger.info("本地输入已就绪: %s", local_path)
            return True
        return self.sftp.fetch(date_str)

    async def run(self, date_str: str) -> PipelineResult:
        """分析与入库、回传；任一步失败即抛出，不会「带病回传」。"""
        self.settings.ensure_directories()
        logger.info("开始处理 %s", date_str)

        outcome = await DialogueAnalyzer(self.client, self.settings).run(date_str)
        # 双保险：失败队列未清空时绝不进入汇总与回传
        if outcome.incomplete or outcome.failed_count:
            raise IncompleteProcessing(
                f"{date_str} 明细不完整（失败 {outcome.failed_count} 条），禁止回传"
            )

        txt_paths = await BusinessSummarizer(
            self.client, self.settings, self.repository
        ).run(date_str, outcome.csv_path, outcome.business_types)

        await asyncio.to_thread(self.sftp.upload_daily_outputs, date_str)
        detail_rows = 0
        if outcome.csv_path.exists():
            with outcome.csv_path.open("r", encoding="utf-8") as file:
                detail_rows = sum(1 for _ in file)
        metrics = {
            "detail_rows": detail_rows,
            "summary_files": len(txt_paths),
            "analyzer_retry_rounds": outcome.retried_count,
            "analyzer_duration_seconds": round(outcome.duration_seconds, 2),
        }
        logger.info("%s 处理完成，指标: %s", date_str, metrics)
        return PipelineResult(
            date_str=date_str,
            csv_path=outcome.csv_path,
            txt_paths=tuple(txt_paths),
            metrics=metrics,
        )
