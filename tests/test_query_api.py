"""查询层离线回归：写侧产物 → 读侧还原 → NDJSON 流式 → 路由。

不连接大模型 / SFTP / 任何外部服务；SQLite 全部落在临时目录。
覆盖日期归一化、占比解析契约、业务白名单、跨业务加权聚合与流式协议。
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import tempfile
import unittest
from collections import Counter
from dataclasses import replace
from pathlib import Path

from reject_reason.api.date_extract import get_date
from reject_reason.api.parsing import (
    normalize_date,
    number2percent,
    percent2number,
    split_body,
    stats_str2dict,
)
from reject_reason.api.query_service import (
    get_summaries,
    load_summary_payload,
    match_business_type,
)
from reject_reason.api.streaming import generate_msg, iter_ndjson_lines
from reject_reason.infra.sqlite_repository import ResultRepository
from reject_reason.models import SummaryRecord
from reject_reason.services.summarizer import BusinessSummarizer
from reject_reason.settings import DEFAULT_BUSINESS_TYPES, Settings

DATE = "20261201"
_SEPARATOR = "\n\n" + "=" * 80 + "\n\n"


def make_body(counter: Counter, suggestion: str) -> str:
    """与 BusinessSummarizer.run 写入库的 body 完全同源。"""
    return BusinessSummarizer._distribution(counter) + _SEPARATOR + suggestion


class ParsingTest(unittest.TestCase):
    def test_normalize_date_accepts_all_llm_variants(self):
        for raw in (
            "20261201", "2026-12-01", "2026/12/1", "2026年12月1日",
            "20261201000000", "2026-12-01 00:00:00",
        ):
            self.assertEqual(normalize_date(raw), DATE, raw)
        for raw in ("", None, "昨天", "abc"):
            self.assertEqual(normalize_date(raw), "", str(raw))

    def test_stats_str2dict_matches_writer_distribution(self):
        counter = Counter({"短秒挂机": 3, "表示流量够用": 1})
        produced = BusinessSummarizer._distribution(counter)
        self.assertEqual(
            stats_str2dict(produced), {"短秒挂机": 75.0, "表示流量够用": 25.0}
        )

    def test_duplicate_labels_are_accumulated_not_dropped(self):
        # 重复标签必须累加，不能丢弃
        self.assertEqual(
            stats_str2dict("短秒挂机 10.00%\n短秒挂机 5.00%\n"),
            {"短秒挂机": 15.0},
        )

    def test_label_with_space_is_not_truncated(self):
        self.assertEqual(
            stats_str2dict("表示 价格太贵 12.50%\n"),
            {"表示 价格太贵": 12.5},
        )

    def test_split_body_and_bad_body(self):
        stats, rec = split_body(make_body(Counter({"短秒挂机": 1}), "建议正文"))
        self.assertIn("短秒挂机", stats)
        self.assertEqual(rec, "建议正文")
        with self.assertRaises(ValueError):
            split_body("缺少分隔符")

    def test_number2percent_zero_total_is_safe(self):
        self.assertEqual(number2percent({}), {})
        self.assertEqual(number2percent({"a": 0}), {})

    def test_percent2number_is_weighted_by_business_count(self):
        self.assertEqual(
            percent2number({"短秒挂机": 50.0, "表示流量够用": 50.0}, 10),
            {"短秒挂机": 5, "表示流量够用": 5},
        )


class FakeModelClient:
    async def complete(self, prompt, user_content):
        return '{"date": "2026-12-01"}'  # 故意带横杠，验证归一化兜底


class QueryServiceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.settings = replace(Settings(), local_output_dir=self.root / "output")
        self.repo = ResultRepository(self.settings.sqlite_path)
        self.repo.save_all(
            [
                SummaryRecord(
                    DATE, "流量包", 4,
                    make_body(Counter({"短秒挂机": 3, "表示流量够用": 1}), "流量包建议"),
                ),
                SummaryRecord(
                    DATE, "宽带新装", 6,
                    make_body(Counter({"短秒挂机": 6}), "宽带新装建议"),
                ),
                SummaryRecord(
                    "20261130", "FTTR", 2,
                    make_body(Counter({"表示新换机": 2}), "旧数据建议"),
                ),
            ]
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_hyphenated_date_hits_the_eight_digit_rows(self):
        rows = asyncio.run(get_summaries(self.settings, "2026-12-01"))
        self.assertEqual(len(rows), 2)
        self.assertEqual({row[0] for row in rows}, {"流量包", "宽带新装"})

    def test_echo_all_merges_businesses_by_weighted_counts(self):
        stats, rec = asyncio.run(load_summary_payload(self.settings, "2026-12-01"))
        self.assertEqual(set(rec), {"流量包", "宽带新装"})
        self.assertEqual(rec["流量包"], "流量包建议")
        # 流量包 4 条(3/1) + 宽带新装 6 条(6/0) → 短秒挂机 9、表示流量够用 1
        self.assertAlmostEqual(stats.get("短秒挂机", 0), 90.0, places=1)
        self.assertAlmostEqual(stats.get("表示流量够用", 0), 10.0, places=1)
        self.assertAlmostEqual(sum(stats.values()), 100.0, places=1)

    def test_echo_one_uses_exact_stored_percent(self):
        stats, rec = asyncio.run(
            load_summary_payload(self.settings, "20261201", "流量包")
        )
        self.assertEqual(stats, {"短秒挂机": 75.0, "表示流量够用": 25.0})
        self.assertEqual(rec, {"流量包": "流量包建议"})

    def test_missing_table_returns_empty_not_error(self):
        empty = replace(Settings(), local_output_dir=self.root / "empty")
        self.assertEqual(asyncio.run(get_summaries(empty, "2026-12-01")), [])

    def test_business_type_matching_uses_settings_whitelist(self):
        self.assertEqual(
            match_business_type("看下升档融权益的复盘", DEFAULT_BUSINESS_TYPES),
            "升档融权益",
        )
        self.assertEqual(
            match_business_type("查一下 FTTR", DEFAULT_BUSINESS_TYPES), "FTTR"
        )
        self.assertIsNone(match_business_type("随便聊聊", DEFAULT_BUSINESS_TYPES))

    def test_get_date_reuses_model_client_and_normalizes(self):
        self.assertEqual(asyncio.run(get_date("查下那天", FakeModelClient())), DATE)

    def test_retention_prunes_rows_inside_database(self):
        self.assertEqual(self.repo.prune(DATE, dry_run=True), 1)
        self.assertEqual(self.repo.prune(DATE, dry_run=False), 1)
        with sqlite3.connect(self.settings.sqlite_path) as conn:
            dates = [r[0] for r in conn.execute('SELECT "date" FROM "daily_rejection_summary"')]
        self.assertEqual(set(dates), {DATE})

    def test_serve_validation_needs_only_model_credentials(self):
        env = {
            "RR_MODEL_NAME": "model",
            "RR_MODEL_BASE_URL": "http://model/v1/chat/completions",
            "RR_MODEL_KEY": "key",
        }
        Settings.from_env(env).validate(strict=True, require_sftp=False)


class StreamingTest(unittest.TestCase):
    def test_ndjson_lines_are_complete_json(self):
        async def collect():
            return [line async for line in iter_ndjson_lines("请指定查询日期", msg_type=5, think=False)]

        lines = asyncio.run(collect())
        self.assertTrue(lines)
        for line in lines:
            self.assertTrue(line.endswith("\n"))
            obj = json.loads(line)
            self.assertEqual(obj["code"], 200)
            self.assertEqual(obj["data"]["type"], 5)
            self.assertFalse(obj["data"]["think"])

    def test_generate_msg_emits_think_then_answer(self):
        async def collect():
            return [
                line
                async for line in generate_msg(
                    {"短秒挂机": 75.0}, {"流量包": "### 综合优化建议\n- 优化话术"}, md_form=True
                )
            ]

        lines = asyncio.run(collect())
        objects = [json.loads(line) for line in lines]
        self.assertEqual(objects[0]["data"]["type"], 4)
        self.assertTrue(objects[0]["data"]["think"])
        self.assertTrue(any(o["data"]["type"] == 5 and not o["data"]["think"] for o in objects))
        joined = "".join(o["data"]["content"] for o in objects)
        self.assertIn("拒绝原因", joined)
        self.assertIn("**流量包**", joined)
        self.assertIn("综合优化建议", joined)

    def test_generate_msg_without_md_form_emits_json_stats(self):
        async def collect():
            return [line async for line in generate_msg({"短秒挂机": 75.0}, {}, md_form=False)]

        objects = [json.loads(line) for line in asyncio.run(collect())]
        self.assertEqual(json.loads(objects[0]["data"]["content"]), {"短秒挂机": 75.0})


try:
    from fastapi.testclient import TestClient
except ImportError:  # pragma: no cover
    WEB_AVAILABLE = False
else:
    WEB_AVAILABLE = True


@unittest.skipUnless(WEB_AVAILABLE, "需要 pip install -e '.[web]'")
class WebRouteTest(unittest.TestCase):
    def setUp(self) -> None:
        from reject_reason.api.app import create_app

        self.tmp = tempfile.TemporaryDirectory()
        self.settings = replace(
            Settings(), local_output_dir=Path(self.tmp.name) / "output"
        )
        ResultRepository(self.settings.sqlite_path).save_all(
            [
                SummaryRecord(
                    DATE, "流量包", 4,
                    make_body(Counter({"短秒挂机": 3, "表示流量够用": 1}), "流量包建议"),
                )
            ]
        )
        self.app = create_app(self.settings)
        self.app.state.model_client = FakeModelClient()
        self.client = TestClient(self.app)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_health(self):
        resp = self.client.get("/api/health")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["summary_rows"], 1)

    def test_echo_all_streams_ndjson(self):
        resp = self.client.post(
            "/api/rejectReasonEchoAll", json={"user_query": "查下昨天的复盘"}
        )
        self.assertEqual(resp.status_code, 200)
        self.assertIn("ndjson", resp.headers["content-type"])
        lines = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
        self.assertTrue(lines)
        self.assertTrue(any("流量包" in o["data"]["content"] for o in lines))

    def test_echo_one_renders_markdown_table(self):
        resp = self.client.post(
            "/api/rejectReasonEchoOne",
            json={"user_query": "查下 2026-12-01 流量包的复盘"},
        )
        objects = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
        joined = "".join(o["data"]["content"] for o in objects)
        self.assertIn("| 拒绝原因 |", joined)
        self.assertIn("短秒挂机", joined)

    def test_echo_one_rejects_missing_business_type(self):
        resp = self.client.post(
            "/api/rejectReasonEchoOne", json={"user_query": "查下昨天的复盘"}
        )
        objects = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
        joined = "".join(o["data"]["content"] for o in objects)
        self.assertIn("请同时指定查询日期和业务类型", joined)
        self.assertIn("升档融权益", joined)  # 白名单来自 Settings


if __name__ == "__main__":
    unittest.main(verbosity=2)
