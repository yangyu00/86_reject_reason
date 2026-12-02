"""优化项离线测试：动态预算、失败队列、重试补跑、处理时限、续跑、保留期清理。

全部注入假客户端 / 临时目录，不连接任何外部服务。
"""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from reject_reason.infra.model_client import ModelClient
from reject_reason.infra.retention import RetentionPolicy
from reject_reason.models import DialogueRecord
from reject_reason.prompts import REJECTION_REASON_PROMPT
from reject_reason.services.analyzer import (
    DialogueAnalyzer,
    ProcessingDeadlineExceeded,
)
from reject_reason.services.failure_queue import FailureItem, FailureQueue
from reject_reason.services.summarizer import BusinessSummarizer
from reject_reason.services.token_budget import TokenBudget, pack_by_budget
from reject_reason.settings import ModelSettings, Settings

DATE_STR = "20261201000000"
GOOD_REASON = '{"reject_reason": "短秒挂机", "analytical_process": "分析A"}'
GOOD_LABEL = '{"label_idx": "1"}'


def make_settings(root: Path, **kwargs) -> Settings:
    config = dict(
        dialogue_chunk_size=0,
        summary_chunk_size=0,
        induction_batch_size=0,
        max_concurrency=2,
        dynamic_chunking=True,
        max_file_process_seconds=5.0,
        failure_retry_interval_seconds=0.01,
        failure_retry_max_interval_seconds=0.02,
        local_input_dir=root / "avl_origin",
        local_output_dir=root / "output",
        retention_days=30,
        remote_retention_enabled=False,
    )
    config.update(kwargs)
    return Settings(**config)


def write_input(settings: Settings, count: int = 3) -> None:
    settings.ensure_directories()
    with settings.input_path(DATE_STR).open("w", encoding="utf-8") as file:
        for index in range(count):
            file.write(
                f"1380000000{index}\t用户说不需要{index}\t客服推销套餐{index}\t修复\t2611\t{index}\n"
            )


class TokenBudgetTest(unittest.TestCase):
    def test_short_texts_pack_into_one_bucket_with_large_window(self):
        lines = ["x" * 100 for _ in range(20)]
        large = TokenBudget(context_window=100_000, max_output_tokens=50, safety_ratio=1.0)
        groups = list(pack_by_budget(lines, render=lambda line: line, budget=large))
        self.assertEqual(len(groups), 1)

    def test_small_window_splits_by_budget_not_by_fixed_count(self):
        lines = ["x" * 100 for _ in range(20)]
        small = TokenBudget(context_window=300, max_output_tokens=50, safety_ratio=1.0)
        groups = list(pack_by_budget(lines, render=lambda line: line, budget=small))
        self.assertGreater(len(groups), 1)
        self.assertEqual(sum(len(group) for group in groups), 20)
        # 每个桶都不超预算
        for group in groups:
            self.assertLessEqual(sum(len(line) for line in group), small.usable)

    def test_max_items_is_a_hard_cap(self):
        budget = replace(
            TokenBudget(context_window=100_000, max_output_tokens=50, safety_ratio=1.0),
            max_items=2,
        )
        groups = list(pack_by_budget(list("abcde"), render=lambda line: line, budget=budget))
        self.assertEqual([len(group) for group in groups], [2, 2, 1])

    def test_single_oversized_item_gets_its_own_bucket(self):
        budget = TokenBudget(context_window=300, max_output_tokens=50, safety_ratio=1.0)
        items = ["small", "x" * 5000, "small"]
        groups = list(pack_by_budget(items, render=lambda line: line, budget=budget))
        self.assertIn(["x" * 5000], [list(group) for group in groups])


class FailureQueueTest(unittest.TestCase):
    def test_save_load_and_clear(self):
        with tempfile.TemporaryDirectory() as tmp:
            queue = FailureQueue(Path(tmp) / "FAILED_20261201.jsonl")
            record = DialogueRecord("13800000001", "用户", "客服", "修复", "2611", "1")
            self.assertEqual(
                queue.save([
                    FailureItem.from_record(2, record),
                    FailureItem.from_record(1, record, last_error="超时"),
                ]),
                2,
            )
            loaded = queue.load()
            self.assertEqual(set(loaded), {1, 2})
            self.assertEqual(loaded[1].last_error, "超时")
            self.assertEqual(loaded[1].dialogue_record().phone, "13800000001")
            queue.save([])
            self.assertFalse(queue.path.exists())
            self.assertEqual(queue.count(), 0)


class FlakyClient:
    """前 fail_times 次返回空串，之后正常，用来验证补跑。"""

    def __init__(self, fail_times: int = 2) -> None:
        self.fail_times = fail_times
        self.calls = 0

    async def batch(self, prompt, user_contents):
        self.calls += 1
        if self.calls <= self.fail_times:
            return ["" for _ in user_contents]
        if prompt.name == "AB_rejection_reason":
            return [GOOD_REASON for _ in user_contents]
        return [GOOD_LABEL for _ in user_contents]


class ToggleClient:
    """第一轮全失败、第二轮全成功，用来验证跨轮次续跑不重复调模型。"""

    def __init__(self) -> None:
        self.succeed = False
        self.reason_calls = 0

    async def batch(self, prompt, user_contents):
        if prompt.name == "AB_rejection_reason":
            self.reason_calls += len(user_contents)
            if not self.succeed:
                return ["" for _ in user_contents]
            return [GOOD_REASON for _ in user_contents]
        return [GOOD_LABEL for _ in user_contents]


class AnalyzerRetryTest(unittest.TestCase):
    def test_retries_until_failure_file_is_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            write_input(settings)
            client = FlakyClient(fail_times=2)

            outcome = asyncio.run(DialogueAnalyzer(client, settings).run(DATE_STR))

            self.assertEqual(outcome.failed_count, 0)
            self.assertEqual(outcome.retried_count, 2)
            self.assertFalse(settings.failure_path(DATE_STR).exists())
            lines = outcome.csv_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 3)
            self.assertTrue(lines[0].startswith("13800000000\t"))
            self.assertTrue(lines[-1].startswith("13800000002\t"))
            self.assertEqual(len(lines[0].split("\t")), 8)

    def test_deadline_stops_retry_and_keeps_failure_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(
                Path(tmp),
                max_file_process_seconds=0.25,
                failure_retry_interval_seconds=0.05,
            )
            write_input(settings)

            with self.assertRaises(ProcessingDeadlineExceeded):
                asyncio.run(DialogueAnalyzer(ToggleClient(), settings).run(DATE_STR))

            self.assertTrue(settings.failure_path(DATE_STR).exists())
            self.assertGreater(FailureQueue(settings.failure_path(DATE_STR)).count(), 0)
            self.assertFalse(settings.csv_path(DATE_STR).exists())

    def test_resume_only_replays_failed_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first = make_settings(
                root,
                max_file_process_seconds=0.12,
                failure_retry_interval_seconds=0.05,
            )
            write_input(first)
            client = ToggleClient()
            with self.assertRaises(ProcessingDeadlineExceeded):
                asyncio.run(DialogueAnalyzer(client, first).run(DATE_STR))
            before = client.reason_calls
            self.assertGreater(before, 0)

            client.succeed = True
            second = make_settings(root)
            outcome = asyncio.run(DialogueAnalyzer(client, second).run(DATE_STR))

            # 只补跑 3 条失败行，没有把已处理过的输入重新喂给模型
            self.assertEqual(client.reason_calls - before, 3)
            self.assertEqual(len(outcome.csv_path.read_text(encoding="utf-8").splitlines()), 3)
            self.assertFalse(second.failure_path(DATE_STR).exists())
            self.assertFalse(second.progress_path(DATE_STR).exists())


class RetentionTest(unittest.TestCase):
    def test_only_expired_contract_files_are_removed(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            settings.ensure_directories()
            old = (date.today() - timedelta(days=40)).strftime("%Y%m%d")
            today = date.today().strftime("%Y%m%d")
            old_input = settings.local_input_dir / f"F09174{old}000000.csv"
            today_input = settings.local_input_dir / f"F09174{today}000000.csv"
            stranger = settings.local_input_dir / "notes.txt"
            old_output = settings.local_output_dir / f"WA0233{old}000000.csv"
            old_state = settings.state_dir / f"FAILED_{old}.jsonl"
            for path in (old_input, today_input, stranger, old_output, old_state):
                path.write_text("x", encoding="utf-8")

            stats = RetentionPolicy(settings, None).cleanup(today=date.today())

            self.assertEqual(stats["local_input"], 1)
            self.assertEqual(stats["local_output"], 1)
            self.assertEqual(stats["local_state"], 1)
            self.assertFalse(old_input.exists())
            self.assertFalse(old_output.exists())
            self.assertFalse(old_state.exists())
            self.assertTrue(today_input.exists())
            self.assertTrue(stranger.exists())

    def test_dry_run_does_not_delete(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp), retention_dry_run=True)
            settings.ensure_directories()
            old = (date.today() - timedelta(days=40)).strftime("%Y%m%d")
            target = settings.local_input_dir / f"F09174{old}000000.csv"
            target.write_text("x", encoding="utf-8")

            stats = RetentionPolicy(settings, None).cleanup(today=date.today())

            self.assertEqual(stats["local_input"], 1)
            self.assertTrue(target.exists())


class _Resp:
    def __init__(self, status: int, payload: dict) -> None:
        self.status = status
        self.headers: dict = {}
        self._payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return None

    def raise_for_status(self) -> None:
        return None

    async def json(self) -> dict:
        return self._payload


class _Session:
    def __init__(self, responses) -> None:
        self._responses = list(responses)
        self.calls = 0
        self.closed = False

    def post(self, url, json, headers):  # noqa: A002 - 对齐 aiohttp 接口
        self.calls += 1
        return self._responses.pop(0)

    async def close(self) -> None:
        self.closed = True


class ModelRetryTest(unittest.TestCase):
    def test_5xx_is_retried_and_result_is_detectable(self):
        settings = ModelSettings(
            tpm_limit=100_000,
            tpm_safety_ratio=1.0,
            tokens_per_char=1.0,
            reserve_output_tokens=0,
            max_retries=2,
            retry_base_seconds=0.0,
            retry_max_seconds=0.0,
            retry_jitter_seconds=0.0,
        )
        client = ModelClient(settings)
        client._session = _Session([
            _Resp(500, {}),
            _Resp(200, {"choices": [{"message": {"content": "OK"}}], "usage": {"total_tokens": 10}}),
        ])

        result = asyncio.run(client.complete_checked(REJECTION_REASON_PROMPT, "用户输入"))

        self.assertTrue(result.ok)
        self.assertEqual(result.text, "OK")
        self.assertEqual(client._session.calls, 2)

    def test_empty_response_is_a_failure_not_a_success(self):
        settings = ModelSettings(
            tpm_limit=100_000, tpm_safety_ratio=1.0, reserve_output_tokens=0,
            max_retries=1, retry_base_seconds=0.0, retry_max_seconds=0.0,
            retry_jitter_seconds=0.0,
        )
        client = ModelClient(settings)
        client._session = _Session([
            _Resp(200, {"choices": [{"message": {"content": ""}}]}),
            _Resp(200, {"choices": [{"message": {"content": ""}}]}),
        ])

        result = asyncio.run(client.complete_checked(REJECTION_REASON_PROMPT, "用户输入"))

        self.assertFalse(result.ok)
        self.assertEqual(client._session.calls, 2)


class EchoClient:
    async def batch(self, prompt, user_contents):
        return ["建议" for _ in user_contents]


class DynamicSummaryTest(unittest.TestCase):
    @staticmethod
    def _segment_count(model: ModelSettings) -> int:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            settings = make_settings(root, model=model)
            settings.ensure_directories()
            data = pd.DataFrame({
                "拒绝原因": ["短秒挂机"] * 20,
                "分析过程": ["客户未表达理由"] * 20,
            })
            ndjson = root / "out.ndjson"
            summarizer = BusinessSummarizer(EchoClient(), settings, None)
            asyncio.run(summarizer._write_suggestions(data, ndjson))
            return len(ndjson.read_text(encoding="utf-8").splitlines())

    def test_larger_context_fewer_segments(self):
        large = ModelSettings(
            context_window=100_000, max_output_tokens=100, tpm_limit=10_000_000,
            tpm_safety_ratio=1.0, tokens_per_char=1.0, reserve_output_tokens=0,
            budget_safety_ratio=1.0,
        )
        small = replace(large, context_window=600)
        self.assertEqual(self._segment_count(large), 1)
        self.assertGreater(self._segment_count(small), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
