"""核心回归：20 小时硬截止 → 部分交付 WA0233 → 回传 → 阶段二仍执行 → 入库 + 回传 WA0235。

用「极短 deadline + 每条有延迟的假客户端」离线模拟 10 万条跑不完的情形，
不连接 SFTP / 外部数据库服务 / 大模型。
"""

from __future__ import annotations

import asyncio
import csv
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from reject_reason.services.analyzer import DialogueAnalyzer
from reject_reason.services.pipeline import Pipeline
from reject_reason.settings import Settings

DATE = "20261201000000"
TOTAL_ROWS = 20


class FakeClient:
    """实现与 ModelClient 相同的 complete_checked / batch 协议。"""

    def __init__(self, delay: float = 0.0):
        self.delay = delay
        self.calls: list[tuple[str, int]] = []

    @staticmethod
    def _text(prompt_name: str) -> str:
        if prompt_name == "AB_rejection_reason":
            return json.dumps(
                {"label_idx": 1, "analytical_process": "客户未表达明确拒绝理由"},
                ensure_ascii=False,
            )
        return "### 综合优化建议\n- 优化话术\n- 优化客群匹配"

    async def complete_checked(self, prompt, user_content, *, validate=None):
        self.calls.append((prompt.name, 1))
        if self.delay:
            await asyncio.sleep(self.delay)
        text = self._text(prompt.name)
        ok = bool(text.strip()) and (validate(text) if validate else True)
        return SimpleNamespace(ok=ok, text=text, error="" if ok else "格式不合规")

    async def batch(self, prompt, contents):
        self.calls.append((prompt.name, len(contents)))
        if self.delay and contents:
            await asyncio.sleep(self.delay * len(contents))
        return [self._text(prompt.name) for _ in contents]

    def reason_calls(self) -> int:
        return sum(count for name, count in self.calls if name == "AB_rejection_reason")


class FakeSftp:
    def __init__(self):
        self.detail_uploads = 0
        self.summary_uploads: list[bool] = []

    def upload_detail(self, date_str):
        self.detail_uploads += 1
        return 1

    def upload_summaries(self, date_str, include_detail=False):
        self.summary_uploads.append(include_detail)
        return 1

    def fetch_daily(self, date_str):
        return True


class FakeRepo:
    def __init__(self):
        self.records = []

    def save_all(self, records):
        self.records.extend(records)
        return len(records)


def make_settings(root: Path, deadline_seconds: float) -> Settings:
    return Settings(
        local_input_dir=root / "inbox",
        local_output_dir=root / "output",
        stage1_deadline_seconds=deadline_seconds,
        stage1_retry_rounds=0,
        stage1_retry_interval_seconds=0.01,
        dynamic_chunking=False,
        dialogue_chunk_size=2,
        summary_chunk_size=100,
        induction_batch_size=10,
        max_concurrency=2,
        allowed_business_types=frozenset({"流量包", "套餐升档"}),
    )


def write_input(root: Path, rows: int = TOTAL_ROWS) -> Path:
    inbox = root / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    path = inbox / f"F09174{DATE}.csv"
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, delimiter="\t", lineterminator="\n")
        for index in range(rows):
            business = "流量包" if index % 2 == 0 else "套餐升档"
            writer.writerow(
                [
                    f"1380000{index:04d}", "客户应答文本", "\\N",
                    business, f"date{index}", f"sid{index}",
                ]
            )
    return path


class DeadlineTest(unittest.TestCase):
    def test_stage1_stops_at_deadline_and_materializes_partial_csv(self):
        async def scenario():
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_input(root)
                settings = make_settings(root, 0.3)
                client = FakeClient(delay=0.05)
                outcome = await DialogueAnalyzer(client, settings).run(DATE)
                rows = []
                csv_path = settings.csv_path(DATE)
                if csv_path.exists():
                    with csv_path.open("r", encoding="utf-8", newline="") as file:
                        rows = [r for r in csv.reader(file, delimiter="\t") if r]
                return outcome, rows

        outcome, rows = asyncio.run(scenario())
        self.assertTrue(outcome.deadline_hit, "必须命中硬截止")
        self.assertTrue(outcome.partial, "必须是部分交付")
        self.assertEqual(outcome.total_rows, TOTAL_ROWS)
        self.assertGreater(outcome.processed_rows, 0)
        self.assertLess(outcome.processed_rows, TOTAL_ROWS)
        self.assertEqual(len(rows), outcome.processed_rows)
        self.assertTrue(all(len(row) == 8 for row in rows))
        self.assertEqual([row[0] for row in rows], sorted(row[0] for row in rows))
        self.assertTrue(all(row[2] == "" for row in rows))  # \N 归一化后透传

    def test_pipeline_uploads_wa0233_then_runs_stage2_and_uploads_wa0235(self):
        async def scenario():
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_input(root)
                settings = make_settings(root, 0.3)
                client = FakeClient(delay=0.05)
                sftp, repo = FakeSftp(), FakeRepo()
                result = await Pipeline(settings, client, sftp, repo).run(DATE)
                txt_paths = sorted((root / "output").glob("WA0235*.txt"))
                bodies = [path.read_text(encoding="utf-8") for path in txt_paths]
                return result, sftp, repo, bodies, settings.csv_path(DATE).exists()

        result, sftp, repo, bodies, detail_exists = asyncio.run(scenario())
        metrics = result.metrics
        self.assertTrue(metrics["deadline_hit"])
        self.assertTrue(metrics["partial"])
        self.assertGreater(metrics["unprocessed_rows"], 0)
        self.assertTrue(detail_exists, "WA0233 必须落盘")
        self.assertEqual(sftp.detail_uploads, 1, "阶段一结束必须立即回传 WA0233")
        self.assertEqual(len(sftp.summary_uploads), 1, "阶段二结束必须回传 WA0235")
        self.assertFalse(sftp.summary_uploads[0], "WA0233 已传成功则无需补传")
        self.assertGreaterEqual(len(repo.records), 1, "汇总必须入库")
        self.assertGreaterEqual(len(bodies), 1, "阶段二必须确实执行并生成 WA0235")
        for body in bodies:
            self.assertIn("\t", body.splitlines()[0])
            self.assertIn("=" * 80, body)
            self.assertIn("### 综合优化建议", body)
            self.assertFalse(body.endswith("\n"))

    def test_full_run_is_not_partial_and_generates_one_summary_per_business(self):
        async def scenario():
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_input(root)
                settings = make_settings(root, 30.0)
                client = FakeClient(delay=0.0)
                sftp, repo = FakeSftp(), FakeRepo()
                result = await Pipeline(settings, client, sftp, repo).run(DATE)
                txt_count = len(list((root / "output").glob("WA0235*.txt")))
                return result, sftp, repo, txt_count

        result, sftp, repo, txt_count = asyncio.run(scenario())
        self.assertFalse(result.metrics["partial"])
        self.assertFalse(result.metrics["deadline_hit"])
        self.assertEqual(result.metrics["processed_rows"], TOTAL_ROWS)
        self.assertEqual(result.metrics["unprocessed_rows"], 0)
        self.assertEqual(txt_count, 2, "两种业务类型各一份 WA0235")
        self.assertEqual(result.metrics["summary_files"], 2)
        self.assertEqual(len(repo.records), 2)
        self.assertEqual(sftp.detail_uploads, 1)

    def test_re_run_only_calls_model_for_unfinished_rows(self):
        async def scenario():
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_input(root)
                client = FakeClient(delay=0.05)
                first = await DialogueAnalyzer(client, make_settings(root, 0.3)).run(DATE)
                calls_after_first = client.reason_calls()
                second = await DialogueAnalyzer(client, make_settings(root, 30.0)).run(DATE)
                return first, second, calls_after_first, client.reason_calls()

        first, second, calls_first, calls_second = asyncio.run(scenario())
        self.assertTrue(first.partial)
        self.assertFalse(second.partial)
        self.assertEqual(second.processed_rows, TOTAL_ROWS)
        self.assertEqual(
            calls_second - calls_first,
            TOTAL_ROWS - first.processed_rows,
            "已完成行不得重复调用模型",
        )

    def test_detail_upload_failure_triggers_compensating_upload(self):
        class FlakySftp(FakeSftp):
            def upload_detail(self, date_str):
                raise OSError("模拟 SFTP 抖动")

        async def scenario():
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_input(root)
                settings = make_settings(root, 30.0)
                sftp, repo = FlakySftp(), FakeRepo()
                result = await Pipeline(settings, FakeClient(), sftp, repo).run(DATE)
                return result, sftp, repo

        result, sftp, repo = asyncio.run(scenario())
        self.assertFalse(result.metrics["detail_uploaded"])
        self.assertTrue(result.metrics["summary_uploaded"])
        self.assertTrue(sftp.summary_uploads[0], "WA0233 必须在阶段二回传时补传")
        self.assertEqual(len(repo.records), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
