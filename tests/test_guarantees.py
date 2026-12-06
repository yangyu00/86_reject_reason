"""三条硬性保证的离线回归（不连 SFTP / 模型 / 外部数据库）。

1. 每日必有回传文件：LLM 全挂 / 阶段一异常 / 硬截止剩余 0 秒 / 阶段二异常，
   四种极端都必须落下 WA0233 + WA0235；被抢占时仍不得落盘。
2. 无限增长防护：崩溃残留的 .part / .tmp / -wal / -shm 会被保留期清掉，
   连续多日运行后目录文件数收敛；回传拿不到文件必须报失败而非假成功。
3. 长久运行：调度主循环单次异常不导致常驻进程退出；超大失败集补跑分批。
"""

from __future__ import annotations

import asyncio
import csv
import json
import os
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from reject_reason.abort import AbortSignal, TaskAborted
from reject_reason.infra.retention import RetentionPolicy, file_date
from reject_reason.infra.sftp_client import SftpGateway
from reject_reason.models import DialogueRecord
from reject_reason.scheduler import DailyScheduler
from reject_reason.services.checkpoint import Stage1Checkpoint
from reject_reason.services.pipeline import Pipeline
from reject_reason.services.summarizer import (
    EMPTY_BUSINESS_TYPE,
    BusinessSummarizer,
)
from reject_reason.settings import Settings

DATE = "20261201000000"


def _write_input(path: Path, rows: int = 5, bad: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, delimiter="\t", lineterminator="\n")
        for i in range(rows):
            row = [f"1380000{i:04d}", "客户应答", "\\N", "流量包", f"d{i}", f"s{i}"]
            writer.writerow(row[:3] if bad else row)


class _FailingClient:
    """所有模型调用都失败 / 返回空。"""

    async def complete_checked(self, prompt, user_content, *, validate=None):
        return SimpleNamespace(ok=False, text="", error="模拟 LLM 全挂")

    async def batch(self, prompt, contents):
        return [""] * len(contents)


class _OkClient:
    async def complete_checked(self, prompt, user_content, *, validate=None):
        text = json.dumps(
            {"label_idx": 1, "analytical_process": "客户未表达明确拒绝理由"},
            ensure_ascii=False,
        )
        return SimpleNamespace(ok=True, text=text, error="")

    async def batch(self, prompt, contents):
        return ["### 综合优化建议\n- 优化话术"] * len(contents)


class _RecordingSftp:
    """校验「回传时文件确实存在」，不存在就抛，模拟真实网关语义。"""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.detail: list[bool] = []
        self.summary: list[tuple[list[str], bool]] = []

    def fetch_daily(self, date_str, abort=None):
        return True

    def upload_detail(self, date_str, abort=None):
        path = self.settings.csv_path(date_str)
        self.detail.append(path.is_file())
        if not path.is_file():
            raise FileNotFoundError("WA0233 不存在")
        return 1

    def upload_summaries(self, date_str, include_detail=False, abort=None):
        paths = sorted(
            str(p) for p in self.settings.local_output_dir.glob(
                f"{self.settings.output_txt_prefix}"
                f"{self.settings.date_prefix(date_str)}*.txt"
            ) if p.is_file()
        )
        self.summary.append((paths, include_detail))
        if not paths:
            raise FileNotFoundError("WA0235 不存在")
        return len(paths)

    def prune_remote(self, cutoff, dry_run=False):
        return {"remote_input": 0, "remote_output": 0}


class _FakeRepo:
    def save_all(self, records):
        return len(records)


def _settings(root: Path, deadline: float = 30.0) -> Settings:
    return Settings(
        local_input_dir=root / "inbox",
        local_output_dir=root / "output",
        stage1_deadline_seconds=deadline,
        stage1_retry_rounds=0,
        stage1_retry_interval_seconds=0.001,
        dynamic_chunking=False,
        dialogue_chunk_size=2,
        max_concurrency=2,
        retention_days=3,
    )


class DailyOutputGuaranteeTest(unittest.IsolatedAsyncioTestCase):
    async def _run(self, *, client, bad=False, deadline=30.0, stage2_boom=False):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            settings = _settings(root, deadline)
            settings.ensure_directories()
            _write_input(settings.input_path(DATE), bad=bad)
            sftp = _RecordingSftp(settings)
            pipeline = Pipeline(settings, client, sftp, _FakeRepo())
            if stage2_boom:
                async def boom(*args, **kwargs):
                    raise RuntimeError("模拟阶段二整体异常")
                with mock.patch.object(BusinessSummarizer, "run", boom):
                    result = await pipeline.run(DATE)
            else:
                result = await pipeline.run(DATE)
            csv_path = settings.csv_path(DATE)
            txts = sorted(settings.local_output_dir.glob("WA0235*.txt"))
            bodies = [p.read_text(encoding="utf-8") for p in txts]
            # 目录随即被 TemporaryDirectory 删除，这里先取快照
            return (
                result, sftp,
                csv_path.is_file(),
                csv_path.stat().st_size if csv_path.is_file() else -1,
                len(txts), bodies,
            )

    @staticmethod
    def _assert_contract(testcase, result, sftp, csv_exists, txt_count, bodies):
        testcase.assertTrue(csv_exists, "必须有 WA0233")
        testcase.assertGreaterEqual(txt_count, 1, "必须有 WA0235")
        testcase.assertTrue(sftp.detail and sftp.detail[0], "回传时 WA0233 必须已存在")
        testcase.assertTrue(sftp.summary and sftp.summary[0][0], "回传时 WA0235 必须已存在")
        for body in bodies:
            testcase.assertIn("\t", body.splitlines()[0])
            testcase.assertIn("=" * 80, body)
            testcase.assertIn("### 综合优化建议", body)
            testcase.assertFalse(body.endswith("\n"))
        testcase.assertTrue(result.metrics["fallback_outputs"])
        testcase.assertTrue(result.metrics["detail_uploaded"])
        testcase.assertTrue(result.metrics["summary_uploaded"])

    async def test_llm_totally_down_still_produces_daily_files(self):
        result, sftp, csv_exists, csv_size, txt_count, bodies = await self._run(
            client=_FailingClient()
        )
        self._assert_contract(self, result, sftp, csv_exists, txt_count, bodies)
        self.assertEqual(result.metrics["processed_rows"], 0)
        self.assertEqual(csv_size, 0)  # 0 行空文件，不伪造明细
        self.assertIn(EMPTY_BUSINESS_TYPE, bodies[0])

    async def test_stage1_exception_still_produces_daily_files(self):
        result, sftp, csv_exists, csv_size, txt_count, bodies = await self._run(
            client=_OkClient(), bad=True
        )
        self._assert_contract(self, result, sftp, csv_exists, txt_count, bodies)
        self.assertIn("ValueError", result.metrics["stage1_error"])

    async def test_zero_remaining_deadline_still_produces_daily_files(self):
        result, sftp, csv_exists, csv_size, txt_count, bodies = await self._run(
            client=_OkClient(), deadline=0.0001
        )
        self._assert_contract(self, result, sftp, csv_exists, txt_count, bodies)
        self.assertTrue(result.metrics["deadline_hit"])

    async def test_stage2_exception_still_produces_daily_files(self):
        result, sftp, csv_exists, csv_size, txt_count, bodies = await self._run(
            client=_OkClient(), stage2_boom=True
        )
        self._assert_contract(self, result, sftp, csv_exists, txt_count, bodies)
        self.assertIn("RuntimeError", result.metrics["stage2_error"])

    async def test_aborted_round_still_produces_nothing(self):
        """抢占优先级高于兜底：不得落盘、不得回传。"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            settings = _settings(root)
            settings.ensure_directories()
            _write_input(settings.input_path(DATE))

            class AbortingClient(_OkClient):
                def __init__(self, signal):
                    self.signal = signal

                async def complete_checked(self, *args, **kwargs):
                    self.signal.abort("到达触发点")
                    return await super().complete_checked(*args, **kwargs)

            signal = AbortSignal()
            sftp = _RecordingSftp(settings)
            pipeline = Pipeline(settings, AbortingClient(signal), sftp, _FakeRepo())
            with self.assertRaises(TaskAborted):
                await pipeline.run(DATE, signal)
            self.assertFalse(settings.csv_path(DATE).exists())
            self.assertEqual(sftp.detail, [])
            self.assertEqual(sftp.summary, [])


class UploadHonestyTest(unittest.TestCase):
    def test_no_file_is_a_failure_not_a_silent_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = _settings(Path(tmp))
            settings.ensure_directories()
            gateway = SftpGateway(settings)
            with self.assertRaises(FileNotFoundError):
                gateway.upload_detail(DATE)
            with self.assertRaises(FileNotFoundError):
                gateway.upload_summaries(DATE)

    def test_abort_still_wins_over_missing_file(self):
        signal = AbortSignal()
        signal.abort("抢占")
        with self.assertRaises(TaskAborted):
            SftpGateway(settings=SimpleNamespace())._upload([], signal)


class LargeFailureTest(unittest.TestCase):
    def test_cache_query_batches_beyond_sqlite_variable_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            cp = Stage1Checkpoint(Path(tmp) / "c.db")
            total = 40_000
            for i in range(total):
                cp.cache_input(i, DialogueRecord(
                    phone="1", user_text="u", seat_text="",
                    business_type="流量包",
                ))
            cp.flush_input()
            got = cp.cached_input_rows(set(range(total)))
            self.assertEqual(len(got), total)
            # 已完成的输入缓存立即释放，未完成行保留供补跑
            cp.mark_batch(done={i: ("x",) * 8 for i in range(100)})
            self.assertEqual(len(cp.cached_input_rows(set(range(100)))), 0)
            self.assertEqual(len(cp.cached_input_rows({100, 101})), 2)
            cp.close()

    def test_retry_round_fetches_cache_in_bounded_batches(self):
        """补跑时单次取回的记录数有上限，不随失败总行数增长。"""
        from reject_reason.services import analyzer as mod

        sizes: list[int] = []
        original = Stage1Checkpoint.cached_input_rows

        def spy(self, row_nos):
            sizes.append(len(row_nos))
            return original(self, row_nos)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            settings = _settings(root)
            settings.ensure_directories()
            _write_input(settings.input_path(DATE), rows=900)
            cp = Stage1Checkpoint(settings.checkpoint_path(DATE))
            for i in range(900):
                cp.cache_input(i, DialogueRecord(
                    phone="1", user_text="u", seat_text="",
                    business_type="流量包",
                ))
                cp.mark_batch(failed={i: "模拟失败"})
            cp.flush_input()
            cp.close()

            async def scenario():
                from dataclasses import replace
                from reject_reason.services.analyzer import StageDeadline

                analyser = mod.DialogueAnalyzer(
                    _OkClient(), replace(settings, stage1_retry_rounds=1)
                )
                # 只跑补跑轮，主轮不消费输入
                with mock.patch.object(Stage1Checkpoint, "cached_input_rows", spy), \
                     Stage1Checkpoint(settings.checkpoint_path(DATE)) as store:
                    return await analyser._retry_rounds(store, StageDeadline(30.0))

            with mock.patch.object(mod.DialogueAnalyzer, "_process_batch",
                                   new=self._noop_batch):
                asyncio.run(scenario())
        self.assertTrue(sizes)
        self.assertLessEqual(max(sizes), mod._RETRY_CACHE_BATCH)
        self.assertGreater(sizes.count(mod._RETRY_CACHE_BATCH), 0)

    @staticmethod
    async def _noop_batch(self, items, deadline):
        return {}, {}


class RetentionGrowthTest(unittest.TestCase):
    def test_file_date_recognizes_transient_suffixes(self):
        self.assertEqual(
            file_date("F0917420260101000000.csv.part", "input"), date(2026, 1, 1)
        )
        self.assertEqual(
            file_date("WA023320260101000000.csv.tmp", "output"), date(2026, 1, 1)
        )
        self.assertEqual(
            file_date("stage1_20260101.db-wal", "state"), date(2026, 1, 1)
        )
        self.assertIsNone(file_date("results.db", "output"))

    def test_stale_transient_files_are_pruned_but_today_is_kept(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            s = _settings(root)
            s.ensure_directories()
            today = date(2026, 12, 6)
            stale = [
                (s.local_input_dir, "F0917420260101000000.csv.part"),
                (s.local_output_dir, "WA023320260101000000.csv.tmp"),
                (s.local_output_dir, "WA023520260101000000.txt.tmp"),
                (s.state_dir, "stage1_20260101.db-wal"),
                (s.state_dir, "stage1_20260101.db-shm"),
            ]
            for folder, name in stale:
                (folder / name).write_text("残留", encoding="utf-8")
            # 当天的临时文件正在写，绝不能被删
            today_part = s.local_input_dir / "F0917420261206000000.csv.part"
            today_part.write_text("进行中", encoding="utf-8")
            # 无法从名字解析日期的 WAL 伴生文件按 mtime 兜底
            wal = s.local_output_dir / "results.db-wal"
            wal.write_text("残留", encoding="utf-8")
            old = __import__("datetime").datetime.combine(
                today - timedelta(days=40), __import__("datetime").time()
            ).timestamp()
            os.utime(wal, (old, old))

            stats = RetentionPolicy(s, None).cleanup(today=today)
            self.assertGreaterEqual(stats["local_input"], 1)
            self.assertGreaterEqual(stats["local_output"], 3)
            self.assertGreaterEqual(stats["local_state"], 2)
            self.assertTrue(today_part.exists(), "当天临时文件不得删除")
            self.assertFalse(wal.exists(), "过期 WAL 伴生文件必须清理")

    def test_directory_size_converges_over_many_days(self):
        """连续 40 天产生文件并逐日清理：文件数收敛，不随天数线性增长。"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            s = _settings(root)
            s.ensure_directories()
            counts = []
            for day in range(40):
                current = date(2026, 1, 1) + timedelta(days=day)
                stamp = current.strftime("%Y%m%d") + "000000"
                (s.local_input_dir / f"F09174{stamp}.csv").write_text("x", encoding="utf-8")
                (s.local_output_dir / f"WA0233{stamp}.csv").write_text("x", encoding="utf-8")
                (s.local_output_dir / f"WA0235{stamp}.txt").write_text("x", encoding="utf-8")
                (s.state_dir / f"stage1_{stamp[:8]}.db").write_text("x", encoding="utf-8")
                # 每天一个中断残留的 .part
                (s.local_input_dir / f"F09174{stamp}.csv.part").write_text("x", encoding="utf-8")
                RetentionPolicy(s, None).cleanup(today=current)
                counts.append(sum(
                    1 for folder in (s.local_input_dir, s.local_output_dir, s.state_dir)
                    for p in folder.iterdir() if p.is_file()
                ))
            # 保留 3 天（含今天）→ 每天 5 类文件 + results.db，上限约 21 个，而非 200 个
            self.assertLessEqual(max(counts[-10:]), 25)
            self.assertLessEqual(counts[-1], counts[10])


class SchedulerResilienceTest(unittest.IsolatedAsyncioTestCase):
    async def test_main_loop_survives_a_single_cycle_exception(self):
        from datetime import datetime

        with tempfile.TemporaryDirectory() as tmp:
            settings = _settings(Path(tmp))
            sleeps: list[float] = []
            calls = {"n": 0}

            async def fake_sleep(seconds):
                sleeps.append(seconds)

            async def flaky_cycle(self):
                calls["n"] += 1
                if calls["n"] == 1:
                    raise RuntimeError("模拟 clock / sleep 偶发异常")

            with mock.patch.object(DailyScheduler, "_one_cycle", flaky_cycle):
                await DailyScheduler(
                    settings, SimpleNamespace(),
                    clock=lambda: datetime(2026, 12, 6, 19, 0),
                    sleep=fake_sleep,
                ).run(max_cycles=3)
        self.assertEqual(calls["n"], 3, "单次异常不得终止常驻调度")
        self.assertTrue(sleeps, "异常后应退避而不是忙循环")


if __name__ == "__main__":
    unittest.main(verbosity=2)
