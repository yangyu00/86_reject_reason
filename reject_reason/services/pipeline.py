"""流程编排：取数就绪 → 阶段一 → 阶段二 → 回传。"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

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
        txt_paths = await BusinessSummarizer(
            self.client, self.settings, self.repository
        ).run(date_str, outcome.csv_path, outcome.business_types)

        await asyncio.to_thread(self.sftp.upload_daily_outputs, date_str)
        logger.info("%s 处理完成，明细 %s，汇总 %d 份", date_str, outcome.csv_path, len(txt_paths))
        return PipelineResult(
            date_str=date_str,
            csv_path=outcome.csv_path,
            txt_paths=tuple(txt_paths),
        )
