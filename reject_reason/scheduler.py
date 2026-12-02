"""每日调度：到点取数（失败重试）→ 跑一次流程 → 保留期清理 → 休眠到次日触发点。

阶段一部分交付（20 小时硬截止）视为当日已完成，只打 WARNING，不再反复重试当天。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from .settings import Settings

if TYPE_CHECKING:
    from .services.pipeline import Pipeline

logger = logging.getLogger(__name__)


def next_run_delay(now: datetime, update_hour: int) -> float:
    """距离今日触发点的秒数；已过触发点则返回 0（立即执行）。"""
    target = now.replace(hour=update_hour, minute=0, second=0, microsecond=0)
    if now < target:
        return (target - now).total_seconds()
    return 0.0


@dataclass(frozen=True)
class DailyScheduler:
    settings: Settings
    pipeline: "Pipeline"

    async def run(self) -> None:
        while True:
            now = datetime.now()
            delay = next_run_delay(now, self.settings.update_hour)
            if delay > 0:
                logger.info("距离 %02d:00 还有 %.0f 秒，进入等待", self.settings.update_hour, delay)
                await asyncio.sleep(delay)

            date_str = datetime.now().strftime("%Y%m%d") + "000000"
            await self._process_date(date_str)

            tomorrow = (datetime.now() + timedelta(days=1)).replace(
                hour=self.settings.update_hour, minute=0, second=0, microsecond=0
            )
            await asyncio.sleep(max((tomorrow - datetime.now()).total_seconds(), 0.0))

    def _cleanup(self) -> None:
        """清理失败不影响主流程，仅记录日志。"""
        from .infra.retention import RetentionPolicy

        try:
            sftp = getattr(self.pipeline, "sftp", None)
            RetentionPolicy(self.settings, sftp).cleanup()
        except Exception:
            logger.exception("保留期清理失败")

    async def _process_date(self, date_str: str) -> None:
        try:
            while not await asyncio.to_thread(self.pipeline.prepare_input, date_str):
                logger.warning(
                    "[%s] 远端当日待处理文件未就绪，%.0f 秒后重试",
                    date_str, self.settings.retry_interval_seconds,
                )
                await asyncio.sleep(self.settings.retry_interval_seconds)
            try:
                result = await self.pipeline.run(date_str)
                if result.metrics.get("partial"):
                    logger.warning("[%s] 当日按部分明细完成，详见指标: %s", date_str, result.metrics)
                else:
                    logger.info("[%s] 当日任务完成: %s", date_str, result.metrics)
            except Exception:
                logger.exception("[%s] 当日任务失败，等待下一轮调度", date_str)
        finally:
            await asyncio.to_thread(self._cleanup)
