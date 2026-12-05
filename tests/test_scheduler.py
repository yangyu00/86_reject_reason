"""调度抢占回归测试（全离线，不连 SFTP / 模型 / 数据库）。

覆盖两类事实：
1. ``next_trigger`` 在任务跨日、于次日触发点之前结束时，返回的是「当天 18:00」
   而不是后天——这正是「5 号 16:00 处理完 4 号文件、18:00 没动作」的根因；
2. 到 18:00 若上一轮未结束，调度器置中止信号 + cancel 旧轮，并立即用当天
   日期开启新一轮；被抢占的轮次不再发起回传。
"""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from reject_reason.abort import AbortSignal, TaskAborted, check_abort
from reject_reason.infra.sftp_client import SftpGateway
from reject_reason.scheduler import DailyScheduler, next_run_delay, next_trigger
from reject_reason.services.pipeline import Pipeline
from reject_reason.settings import Settings

HOUR = 18


class NextTriggerTest(unittest.TestCase):
    def test_before_trigger_returns_today(self):
        now = datetime(2026, 12, 5, 17, 59, 59)
        self.assertEqual(next_trigger(now, HOUR), datetime(2026, 12, 5, 18, 0, 0))

    def test_exactly_at_trigger_returns_tomorrow(self):
        """同一触发点不能被重复触发。"""
        now = datetime(2026, 12, 5, 18, 0, 0)
        self.assertEqual(next_trigger(now, HOUR), datetime(2026, 12, 6, 18, 0, 0))

    def test_after_trigger_returns_tomorrow(self):
        now = datetime(2026, 12, 5, 20, 0, 0)
        self.assertEqual(next_trigger(now, HOUR), datetime(2026, 12, 6, 18, 0, 0))

    def test_cross_day_completion_still_targets_same_day_18(self):
        """核心回归：5 号 16:00 完成上一轮，下一个触发点仍是 5 号 18:00。"""
        finished = datetime(2026, 12, 5, 16, 0, 0)
        target = next_trigger(finished, HOUR)
        self.assertEqual(target, datetime(2026, 12, 5, 18, 0, 0))
        self.assertEqual((target - finished).total_seconds(), 7200.0)

    def test_old_buggy_formula_skips_a_day(self):
        """记录旧实现的错误结果，防止有人改回「完成时刻 + 1 天」。"""
        finished = datetime(2026, 12, 5, 16, 0, 0)
        old = (finished + timedelta(days=1)).replace(
            hour=HOUR, minute=0, second=0, microsecond=0
        )
        self.assertEqual(old, datetime(2026, 12, 6, 18, 0, 0))
        self.assertNotEqual(old, next_trigger(finished, HOUR))

    def test_startup_delay_keeps_immediate_run_after_trigger(self):
        self.assertEqual(next_run_delay(datetime(2026, 12, 5, 16, 0), HOUR), 7200.0)
        self.assertEqual(next_run_delay(datetime(2026, 12, 5, 20, 0), HOUR), 0.0)


class AbortBoundaryTest(unittest.IsolatedAsyncioTestCase):
    def test_check_abort_raises_only_after_abort(self):
        signal = AbortSignal()
        check_abort(None)
        check_abort(signal)
        signal.abort("到点")
        with self.assertRaises(TaskAborted):
            check_abort(signal)

    def test_upload_refuses_to_start_when_aborted(self):
        """被抢占的轮次连回传连接都不再建立。"""
        signal = AbortSignal()
        signal.abort("抢占")
        gateway = SftpGateway(settings=SimpleNamespace())
        with self.assertRaises(TaskAborted):
            gateway._upload([], signal)

    async def test_safe_does_not_swallow_abort_as_upload_failure(self):
        """抢占不能被降级成「回传失败」后继续阶段二。"""
        signal = AbortSignal()
        signal.abort("抢占")
        called = []

        async def fn():
            called.append(True)

        with self.assertRaises(TaskAborted):
            await Pipeline._safe(fn, "WA0233 回传", signal)
        self.assertEqual(called, [])


class _Clock:
    def __init__(self, start: datetime):
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class _FakePipeline:
    """默认第一轮永久挂住（模拟跨日未处理完），第二轮立即完成。"""

    def __init__(self, hang_first: bool = True):
        self.hang_first = hang_first
        self.runs: list[str] = []
        self.prepared: list[str] = []
        self.aborts: list[AbortSignal] = []
        self.deadlines: list = []
        self.sftp = None

    def prepare_input(self, date_str, abort=None):
        self.prepared.append(date_str)
        return True

    async def run(self, date_str, abort=None, stage1_deadline_at=None):
        self.runs.append(date_str)
        self.aborts.append(abort)
        self.deadlines.append(stage1_deadline_at)
        if self.hang_first and len(self.runs) == 1:
            await asyncio.Event().wait()
        return SimpleNamespace(metrics={})


class SchedulerPreemptionTest(unittest.IsolatedAsyncioTestCase):
    def _make(self, start, hang_first=True):
        clock = _Clock(start)
        sleeps: list[float] = []

        async def fake_sleep(seconds):
            sleeps.append(seconds)
            clock.advance(seconds)

        pipeline = _FakePipeline(hang_first=hang_first)
        settings = Settings(
            update_hour=HOUR,
            retry_interval_seconds=600.0,
            stage1_buffer_hours=4.0,
        )
        scheduler = DailyScheduler(
            settings, pipeline, clock=clock, sleep=fake_sleep
        )
        return scheduler, pipeline, sleeps

    async def test_at_18_aborts_previous_round_and_starts_today(self):
        scheduler, pipeline, sleeps = self._make(datetime(2026, 12, 4, 18, 0, 0))
        outcomes = [False, True]  # 第一轮到点未完成，第二轮正常完成

        async def fake_await(self, task, seconds):
            outcome = outcomes.pop(0) if outcomes else True
            if not outcome:
                # 先让旧轮真正跑起来（进入 run 并挂住），再模拟触发点到达。
                await asyncio.wait({task}, timeout=0.05)
                return False
            done, _ = await asyncio.wait({task}, timeout=0.2)
            return task in done

        with patch.object(DailyScheduler, "_cleanup", lambda self: None), patch.object(
            DailyScheduler, "_await_cycle", new=fake_await
        ):
            await scheduler.run(max_cycles=2)

        self.assertEqual(pipeline.runs, ["20261204000000", "20261205000000"])
        self.assertEqual(pipeline.prepared, ["20261204000000", "20261205000000"])
        self.assertTrue(pipeline.aborts[0].aborted, "上一轮必须被置中止信号")
        self.assertFalse(pipeline.aborts[1].aborted, "新一轮必须是干净的")
        self.assertEqual(sleeps[0], 86400.0, "只睡到 5 号 18:00，不得跳到 6 号")
        # 缓冲 4 小时：每轮阶段一都必须在「触发线 - 4h」= 14:00 结束单条处理
        self.assertEqual(
            pipeline.deadlines,
            [datetime(2026, 12, 5, 14, 0, 0), datetime(2026, 12, 6, 14, 0, 0)],
        )

    async def test_completed_round_does_not_duplicate_same_day(self):
        """两轮都正常完成：日期连续推进，不会在同一天重复跑。"""
        scheduler, pipeline, sleeps = self._make(
            datetime(2026, 12, 4, 18, 0, 0), hang_first=False
        )

        async def fake_await(self, task, seconds):
            done, _ = await asyncio.wait({task}, timeout=0.2)
            return task in done

        with patch.object(DailyScheduler, "_cleanup", lambda self: None), patch.object(
            DailyScheduler, "_await_cycle", new=fake_await
        ):
            await scheduler.run(max_cycles=2)

        self.assertEqual(pipeline.runs, ["20261204000000", "20261205000000"])
        self.assertEqual(sleeps, [86400.0, 86400.0])
        self.assertFalse(any(a.aborted for a in pipeline.aborts))


class PreemptedPipelineTest(unittest.IsolatedAsyncioTestCase):
    """整条流水线在处理途中被抢占时，不得物化 WA0233、不得回传。"""

    async def test_mid_run_abort_stops_before_materialize_and_upload(self):
        from tests.test_deadline import (
            DATE,
            FakeClient,
            FakeRepo,
            FakeSftp,
            make_settings,
            write_input,
        )

        class AbortingClient(FakeClient):
            def __init__(self, signal):
                super().__init__(delay=0.0)
                self.signal = signal

            async def complete_checked(self, prompt, user_content, *, validate=None):
                result = await super().complete_checked(
                    prompt, user_content, validate=validate
                )
                self.signal.abort("到达 18:00 触发点")
                return result

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_input(root)
            settings = make_settings(root, 60.0)  # 不让 20h 截止先触发
            signal = AbortSignal()
            sftp = FakeSftp()
            pipeline = Pipeline(
                settings=settings,
                client=AbortingClient(signal),
                sftp=sftp,
                repository=FakeRepo(),
            )
            with self.assertRaises(TaskAborted):
                await pipeline.run(DATE, signal)

            self.assertFalse(
                settings.csv_path(DATE).exists(), "被抢占轮次不应生成 WA0233"
            )
            self.assertEqual(sftp.detail_uploads, 0, "被抢占轮次不应回传 WA0233")
            self.assertEqual(sftp.summary_uploads, [], "被抢占轮次不应回传 WA0235")


if __name__ == "__main__":
    unittest.main()
