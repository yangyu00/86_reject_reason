"""本轮性能优化的离线回归（不连 SFTP / 模型 / 外部数据库）。

覆盖：TPM 限流器锁外等待与结算唤醒、checkpoint WAL + 合并事务 + 输入行缓存、
阶段一输入完整解析一遍且补跑不回读、阶段二有界任务池、查询日期本地短路、
配置声明表与 dataclass 默认值一致性。
"""

from __future__ import annotations

import asyncio
import csv
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from reject_reason.api.date_extract import extract_date_locally, get_date
from reject_reason.infra.rate_limiter import TPMLimiter
from reject_reason.models import DialogueRecord
from reject_reason.prompts import PRODUCT_OPT_PART_PROMPT
from reject_reason.services import analyzer as analyzer_module
from reject_reason.services.analyzer import DialogueAnalyzer
from reject_reason.services.checkpoint import Stage1Checkpoint
from reject_reason.services.summarizer import BusinessSummarizer
from reject_reason.settings import (
    _MODEL_FIELDS,
    _SETTINGS_FIELDS,
    Settings,
)

DATE = "20261201000000"


def _row(no: int) -> tuple[str, ...]:
    return (
        f"1380000{no:04d}", "用户对话", "客服对话", f"分析过程{no}",
        "短秒挂机", "流量包", f"date{no}", f"sid{no}",
    )


class _OkClient:
    async def complete_checked(self, prompt, user_content, *, validate=None):
        text = json.dumps(
            {"label_idx": 1, "analytical_process": "客户未表达明确拒绝理由"},
            ensure_ascii=False,
        )
        return SimpleNamespace(ok=True, text=text, error="")


class _FlakyClient:
    """前两次调用失败，用于触发阶段一的失败补跑。"""

    def __init__(self):
        self.calls = 0

    async def complete_checked(self, prompt, user_content, *, validate=None):
        self.calls += 1
        ok = self.calls > 2
        text = json.dumps(
            {"label_idx": 1, "analytical_process": "客户未表达明确拒绝理由"},
            ensure_ascii=False,
        )
        return SimpleNamespace(ok=ok, text=text, error="" if ok else "模拟失败")


class _TrackingClient:
    """记录在途并发与每条请求的启动时刻，用于验证任务池补位行为。"""

    def __init__(self):
        self.inflight = 0
        self.peak = 0
        self.starts: list[float] = []

    async def batch(self, prompt, contents):
        self.inflight += len(contents)
        self.peak = max(self.peak, self.inflight)
        start = time.monotonic()
        self.starts.append(start)
        # 第一条故意慢：若是「整批 gather」，后续任务会被它拖住。
        await asyncio.sleep(0.08 if len(self.starts) == 1 else 0.005)
        self.inflight -= len(contents)
        return ["### 综合优化建议\n- 优化话术"] * len(contents)


class _FakeRepo:
    def save_all(self, records):
        return len(records)


def _write_input(path: Path, rows: int = 12) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, delimiter="\t", lineterminator="\n")
        for i in range(rows):
            writer.writerow(
                [
                    f"1380000{i:04d}", "客户应答文本", "\\N",
                    "流量包", f"date{i}", f"sid{i}",
                ]
            )


class TPMLimiterOptimizationTest(unittest.IsolatedAsyncioTestCase):
    async def test_settle_is_not_blocked_while_acquire_waits(self):
        lim = TPMLimiter(tpm_limit=10, window_seconds=0.6, safety_ratio=1.0)
        ticket = await lim.acquire(10)              # 占满整个窗口
        waiter = asyncio.create_task(lim.acquire(1))
        await asyncio.sleep(0.05)                  # 确保 waiter 已进入等待
        started = time.perf_counter()
        await lim.settle(ticket, 1)                # 退还 9 tokens
        blocked = time.perf_counter() - started
        await asyncio.wait_for(waiter, timeout=1.0)
        self.assertLess(blocked, 0.2, "结算不应被等待中的 acquire 阻塞")
        self.assertGreaterEqual(await waiter, 1)

    async def test_settle_wakes_waiter_before_window_expires(self):
        lim = TPMLimiter(tpm_limit=10, window_seconds=5.0, safety_ratio=1.0)
        ticket = await lim.acquire(10)
        waiter = asyncio.create_task(lim.acquire(1))
        await asyncio.sleep(0.02)
        started = time.perf_counter()
        await lim.settle(ticket, 1)
        await asyncio.wait_for(waiter, timeout=0.5)
        self.assertLess(time.perf_counter() - started, 0.5)


class CheckpointOptimizationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / ".state" / "stage1_20261201.db"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_wal_and_synchronous_normal(self):
        with Stage1Checkpoint(self.path) as store:
            mode = store._db.execute("PRAGMA journal_mode").fetchone()[0]
            sync = store._db.execute("PRAGMA synchronous").fetchone()[0]
        self.assertEqual(str(mode).lower(), "wal")
        self.assertEqual(int(sync), 1)  # NORMAL

    def test_mark_batch_commits_once_and_keeps_state(self):
        with Stage1Checkpoint(self.path) as store:
            commits: list[str] = []
            store._db.set_trace_callback(
                lambda sql: commits.append(sql)
                if sql.strip().upper().startswith("COMMIT")
                else None
            )
            store.mark_batch({1: _row(1)}, {2: "timeout"})
            self.assertEqual(len(commits), 1, "done + failed 必须合并为一次事务")
            self.assertEqual(store.done_row_nos(), {1})
            self.assertEqual(store.failed_row_nos(), [2])

    def test_cached_input_row_roundtrip(self):
        record = DialogueRecord(
            phone="13800000001", user_text="用户", seat_text="客服",
            business_type="流量包", date_value="d1", strategy_id="s1",
        )
        with Stage1Checkpoint(self.path) as store:
            store.cache_input(7, record)
            store.flush_input()
            self.assertEqual(store.cached_input_rows({7}), {7: record})
            self.assertEqual(store.cached_input_rows(set()), {})


class InputScanOptimizationTest(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _settings(root: Path, **kwargs) -> Settings:
        params = dict(
            local_input_dir=root / "inbox",
            local_output_dir=root / "output",
            stage1_deadline_seconds=30,
            stage1_retry_rounds=1,
            stage1_retry_interval_seconds=0.001,
            dynamic_chunking=False,
            dialogue_chunk_size=4,
        )
        params.update(kwargs)
        return Settings(**params)

    async def test_full_run_parses_input_exactly_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_input(root / "inbox" / f"F09174{DATE}.csv")
            original = analyzer_module.iter_input_records
            calls = {"n": 0}

            def counting(path):
                calls["n"] += 1
                yield from original(path)

            with mock.patch.object(analyzer_module, "iter_input_records", counting):
                outcome = await DialogueAnalyzer(
                    _OkClient(), self._settings(root)
                ).run(DATE)
            self.assertEqual(calls["n"], 1, "输入完整解析只能有一遍")
            self.assertEqual(outcome.total_rows, 12)
            self.assertEqual(outcome.processed_rows, 12)
            self.assertFalse(outcome.partial)

    async def test_retry_round_does_not_reread_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_input(root / "inbox" / f"F09174{DATE}.csv", rows=8)
            original = analyzer_module.iter_input_records
            calls = {"n": 0}

            def counting(path):
                calls["n"] += 1
                yield from original(path)

            with mock.patch.object(analyzer_module, "iter_input_records", counting):
                outcome = await DialogueAnalyzer(
                    _FlakyClient(), self._settings(root)
                ).run(DATE)
            self.assertEqual(calls["n"], 1, "补跑应从 checkpoint 缓存取，不回读输入")
            self.assertEqual(outcome.total_rows, 8)
            self.assertEqual(outcome.processed_rows, 8)


class Stage2PoolOptimizationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.settings = Settings(
            dynamic_chunking=False,
            summary_chunk_size=1,
            induction_batch_size=2,
            max_concurrency=3,
        )

    async def test_pool_bounds_inflight_and_refills_without_head_blocking(self):
        client = _TrackingClient()
        summarizer = BusinessSummarizer(client, self.settings, _FakeRepo())
        jobs = [(i, f"prompt-{i}") for i in range(9)]
        result = await summarizer._pool(PRODUCT_OPT_PART_PROMPT, jobs)
        self.assertEqual(len(result), 9)
        self.assertEqual([key for key, _ in result], list(range(9)))
        self.assertLessEqual(client.peak, 3, "在途数不得超过 max_concurrency")
        # 第 4 条应在慢任务结束前就补位启动，而不是等整批 gather 完成。
        self.assertLess(client.starts[3] - client.starts[0], 0.05)

    async def test_suggestions_still_produces_a_concrete_answer(self):
        client = _TrackingClient()
        summarizer = BusinessSummarizer(client, self.settings, _FakeRepo())
        text = await summarizer._suggestions(
            [f"{i}. 短秒挂机: 客户快速挂机" for i in range(1, 9)]
        )
        self.assertTrue(text.strip())
        self.assertLessEqual(client.peak, 3)


class DateShortcutTest(unittest.IsolatedAsyncioTestCase):
    async def test_explicit_date_skips_model_call(self):
        calls: list[str] = []

        class Client:
            async def complete(self, prompt, user_content):
                calls.append(user_content)
                return '{"date": "2026-12-01"}'

        client = Client()
        self.assertEqual(
            await get_date("查一下 2026-12-01 流量包的复盘", client), "20261201"
        )
        self.assertEqual(calls, [], "问话里已有明确日期时不应发起模型往返")
        self.assertEqual(await get_date("查下那天", client), "20261201")
        self.assertEqual(len(calls), 1, "相对日期仍应走模型抽取")

    def test_local_extractor_is_strict(self):
        self.assertEqual(extract_date_locally("20261122000000"), "20261122")
        self.assertEqual(extract_date_locally("2026/12/1 复盘"), "20261201")
        self.assertEqual(extract_date_locally("查下 13800138000 的记录"), "")
        self.assertEqual(extract_date_locally("20260230 的复盘"), "")
        self.assertEqual(extract_date_locally("帮我查下昨天"), "")


class SettingsTableTest(unittest.TestCase):
    def test_table_defaults_match_dataclass_defaults(self):
        settings = Settings.from_env({})
        for spec in _SETTINGS_FIELDS:
            self.assertEqual(getattr(settings, spec.attr), spec.default, spec.key)
        for spec in _MODEL_FIELDS:
            self.assertEqual(getattr(settings.model, spec.attr), spec.default, spec.key)
        self.assertEqual(settings.stage1_buffer_hours, 4.0)

    def test_overrides_and_removed_dead_key(self):
        settings = Settings.from_env({
            "RR_MAX_CONCURRENCY": "5",
            "RR_MODEL_MAX_INPUT_TOKENS": "8192",
            "RR_DYNAMIC_CHUNKING": "false",
            "RR_STAGE2_DEADLINE_SECONDS": "99",   # 已移除的未生效项，应被安全忽略
        })
        self.assertEqual(settings.max_concurrency, 5)
        self.assertEqual(settings.model.max_input_tokens, 8192)
        self.assertFalse(settings.dynamic_chunking)
        self.assertFalse(hasattr(settings, "stage2_deadline_seconds"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
