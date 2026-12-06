"""每日调度：取数 → 跑一次流程 → 保留期清理 → 等到下一个触发点。

抢占语义：
- 每天 ``RR_UPDATE_HOUR``:00 是**硬触发点**。到点时若上一轮尚未结束，
  无条件终止它（置 AbortSignal + cancel asyncio.Task），并立即以触发当天的
  日期开启新一轮；
- 上一轮已正常结束则安静等待到触发点，不再用「完成时刻 + 1 天」推算；
- 文件未就绪只在本轮触发窗口内重试，绝不挤占下一个触发点。

阶段一部分交付（缓冲时间倒推的绝对截止）仍视为当日已完成，只打 WARNING，不反复重试当天。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Awaitable, Callable

from .abort import AbortSignal, TaskAborted, check_abort
from .settings import Settings

if TYPE_CHECKING:
    from .services.pipeline import Pipeline

logger = logging.getLogger(__name__)

# 被 cancel 的任务最多等这么久收尾；超时直接开新轮，保证 18:00 准点。
CANCEL_SETTLE_SECONDS = 5.0


def next_run_delay(now: datetime, update_hour: int) -> float:
    """距离今日触发点的秒数；已过触发点则返回 0（立即执行）。仅用于进程首次启动。"""
    target = now.replace(hour=update_hour, minute=0, second=0, microsecond=0)
    if now < target:
        return (target - now).total_seconds()
    return 0.0


def next_trigger(now: datetime, update_hour: int) -> datetime:
    """严格晚于 ``now`` 的下一个每日触发点。

    与 ``next_run_delay`` 的区别：``now`` 恰好落在触发点上时返回「明天」，
    避免同一轮被重复触发。

    任务跨日完成后必须用本函数算终止线，不能用「完成时刻 + 1 天」——后者
    在任务于次日触发点之前结束时，会把下一次触发排到后天，直接跳过当天。
    """
    target = now.replace(hour=update_hour, minute=0, second=0, microsecond=0)
    if now >= target:
        target += timedelta(days=1)
    return target


def _consume_task_exception(task: asyncio.Task) -> None:
    """被放弃等待的任务若最终异常退出，消费异常避免 'never retrieved' 警告。"""
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.error("调度轮次异常退出: %r", exc)


@dataclass(frozen=True)
class DailyScheduler:
    settings: Settings
    pipeline: "Pipeline"
    # 注入点：生产取进程本地时间 / 真实 sleep；离线回归可替换为假时钟。
    clock: Callable[[], datetime] = field(default=datetime.now)
    sleep: Callable[[float], Awaitable[None]] = field(default=asyncio.sleep)

    async def run(self, max_cycles: int | None = None) -> None:
        """常驻调度。``max_cycles`` 仅供离线回归测试收敛，生产保持 None。"""
        delay = next_run_delay(self.clock(), self.settings.update_hour)
        if delay > 0:
            logger.info(
                "距离 %02d:00 还有 %.0f 秒，进入等待",
                self.settings.update_hour, delay,
            )
            await self.sleep(delay)

        cycles = 0
        while max_cycles is None or cycles < max_cycles:
            cycles += 1
            try:
                await self._one_cycle()
            except asyncio.CancelledError:
                raise
            except Exception:
                # 常驻进程不能因为一次 clock / sleep / create_task 异常就退出。
                # 轮次任务内部已有独立兜底，这里只护住调度主循环本身。
                backoff = min(self.settings.retry_interval_seconds, 60.0)
                logger.exception(
                    "调度主循环异常，本轮跳过，%.0f 秒后重新计算触发点", backoff
                )
                try:
                    await self.sleep(backoff)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("调度退避等待失败，直接进入下一轮")

    async def _one_cycle(self) -> None:
        """单个触发周期；异常由 ``run`` 的主循环兜住并退避重试。"""
        now = self.clock()
        # 每轮都按触发时刻重新取当天日期，绝不沿用上一轮的 date_str。
        date_str = now.strftime("%Y%m%d") + "000000"
        trigger = next_trigger(now, self.settings.update_hour)
        seconds = max((trigger - self.clock()).total_seconds(), 0.0)
        # 缓冲时间：阶段一必须在 trigger - buffer 之前结束单条处理，
        # 余量留给阶段二（汇总 / 入库 / 回传）与 18:00 抢占收尾。
        stage1_deadline_at = self.settings.stage1_deadline_at(trigger)
        abort = AbortSignal()

        logger.info(
            "[%s] 开启本轮，强制终止线 %s（%.0f 秒后），阶段一单条处理截止 %s（缓冲 %.2fh）",
            date_str, trigger.strftime("%Y-%m-%d %H:%M:%S"), seconds,
            stage1_deadline_at.strftime("%Y-%m-%d %H:%M:%S"),
            self.settings.stage1_buffer_hours,
        )
        task = asyncio.create_task(
            self._process_date(date_str, abort, trigger, stage1_deadline_at),
            name=f"daily-{date_str[:8]}",
        )
        task.add_done_callback(_consume_task_exception)

        finished = await self._await_cycle(task, seconds)
        if not finished:
            logger.warning(
                "到达 %02d:00 触发点，[%s] 上一轮仍未结束：无条件终止，"
                "立即尝试开启当天任务",
                self.settings.update_hour, date_str,
            )
            # 先置信号，阻止 to_thread 里的同步 IO 继续启动新的下载/回传；
            # 再 cancel，中断纯 async 的模型调用与 sleep。
            abort.abort(f"到达 {trigger:%Y-%m-%d %H:%M} 触发点，上一轮被抢占")
            task.cancel()
            await self._settle(task)

        remaining = max((trigger - self.clock()).total_seconds(), 0.0)
        if remaining > 0:
            logger.info("本轮已收束，距离下一触发点还有 %.0f 秒", remaining)
            await self.sleep(remaining)

    @staticmethod
    async def _await_cycle(task: asyncio.Task, seconds: float) -> bool:
        """等到任务自然结束或到达触发点；返回 True 表示任务自然结束。

        刻意不用 ``asyncio.wait_for``：它超时后会无限等待被 cancel 的任务收尾，
        而 ``to_thread`` 里的同步 SFTP 无法强制中断，会把新任务卡在 18:00 之后。
        """
        done, _ = await asyncio.wait({task}, timeout=seconds)
        return task in done

    @staticmethod
    async def _settle(task: asyncio.Task) -> None:
        """给被取消的任务一个有限收尾窗口；超时即放弃等待，保证准点开新轮。"""
        if task.done():
            return
        done, _ = await asyncio.wait({task}, timeout=CANCEL_SETTLE_SECONDS)
        if not done:
            logger.warning(
                "上一轮在 %.0f 秒内未收尾（同步 IO 线程无法强制中断）；"
                "已置中止信号阻止其继续落盘/回传，直接开启当天任务",
                CANCEL_SETTLE_SECONDS,
            )

    def _cleanup(self) -> None:
        """清理失败不影响主流程，仅记录日志。"""
        from .infra.retention import RetentionPolicy

        try:
            RetentionPolicy(self.settings, self.pipeline.sftp).cleanup()
        except Exception:
            logger.exception("保留期清理失败")

    async def _process_date(
        self,
        date_str: str,
        abort: AbortSignal,
        trigger: datetime,
        stage1_deadline_at: datetime | None = None,
    ) -> None:
        try:
            # 文件未就绪时只在本轮窗口内重试；到触发点立刻放手，不挤占下一天。
            while not await asyncio.to_thread(
                self.pipeline.prepare_input, date_str, abort
            ):
                check_abort(abort)
                remaining = max((trigger - self.clock()).total_seconds(), 0.0)
                if remaining <= 0:
                    logger.warning(
                        "[%s] 到达下一触发点仍未取到当日文件，停止本轮重试", date_str
                    )
                    return
                wait = min(self.settings.retry_interval_seconds, remaining)
                logger.warning(
                    "[%s] 远端当日待处理文件未就绪，%.0f 秒后重试", date_str, wait
                )
                await self.sleep(wait)

            try:
                result = await self.pipeline.run(
                    date_str, abort, stage1_deadline_at=stage1_deadline_at
                )
                if result.metrics.get("partial"):
                    logger.warning(
                        "[%s] 当日按部分明细完成，详见指标: %s", date_str, result.metrics
                    )
                else:
                    logger.info("[%s] 当日任务完成: %s", date_str, result.metrics)
            except TaskAborted:
                logger.warning("[%s] 任务在触发点被终止，不再落盘 / 回传", date_str)
            except Exception:
                logger.exception("[%s] 当日任务失败，等待下一轮调度", date_str)
        except TaskAborted:
            logger.warning("[%s] 取数阶段被下一触发点抢占", date_str)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("[%s] 本轮异常终止，等待下一触发点", date_str)
        finally:
            # 被抢占的轮次不再做保留期清理（处于取消态时 await 会立刻抛 CancelledError）。
            if not abort.aborted:
                await asyncio.to_thread(self._cleanup)
