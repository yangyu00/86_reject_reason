"""覆盖：文本工具、提示词、配置路径工厂、调度计算、TPM 限流、阶段一/阶段二编排。"""

from __future__ import annotations

import asyncio
import csv
import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from reject_reason.dotenv import apply_env_file, parse_env_file
from reject_reason.infra.model_client import ModelClient
from reject_reason.infra.rate_limiter import TPMLimiter, estimate_tokens
from reject_reason.models import AnalysisResult
from reject_reason.prompts import (
    LABELS,
    LABEL_RETARGET_PROMPT,
    PRODUCT_OPT_PART_PROMPT,
    PRODUCT_OPT_SUM_PROMPT,
    REJECTION_REASON_PROMPT,
)
from reject_reason.scheduler import next_run_delay
from reject_reason.services.analyzer import (
    DialogueAnalyzer,
    iter_input_batches,
    normalize_input_chunk,
    normalize_input_row,
)
from reject_reason.services.pipeline import Pipeline
from reject_reason.services.summarizer import BusinessSummarizer
from reject_reason.settings import ModelSettings, Settings
from reject_reason.utils.text import batched, chunked, mask_phone_numbers, parse_model_json, strip_think

DATE_STR = "20261201000000"


class FakeClient:
    """按提示词名返回固定响应，避免真实网络调用。"""

    RESPONSES = {
        "AB_rejection_reason": '{"reject_reason": "表示流量够用", "analytical_process": "分析A"}',
        "label_retarget": '{"label_idx": "2"}',
        "AB_product_opt_part": "建议A",
        "AB_product_opt_sum": "建议A",
    }

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    async def batch(self, prompt, user_contents):
        self.calls.append((prompt.name, len(user_contents)))
        return [self.RESPONSES.get(prompt.name, "") for _ in user_contents]


class FakeRepository:
    def __init__(self) -> None:
        self.saved: list = []

    def save(self, record) -> None:
        self.saved.append(record)


def make_settings(root: Path) -> Settings:
    return Settings(
        dialogue_chunk_size=2,
        summary_chunk_size=2,
        induction_batch_size=2,
        max_concurrency=2,
        local_input_dir=root / "avl_origin",
        local_output_dir=root / "output",
    )


class TextUtilsTest(unittest.TestCase):
    def test_strip_think(self):
        self.assertEqual(strip_think("<think>内部推理</think>答案"), "答案")

    def test_parse_json_block(self):
        raw = '<think>嗯</think>```json\n{"reject_reason": "短秒挂机"}\n```'
        self.assertEqual(parse_model_json(raw)["reject_reason"], "短秒挂机")

    def test_parse_chinese_punctuation(self):
        self.assertEqual(parse_model_json('{“label_idx”： “2”}')["label_idx"], "2")

    def test_parse_failure_returns_empty_dict(self):
        self.assertEqual(parse_model_json("模型没返回 JSON"), {})
        self.assertEqual(parse_model_json(None), {})

    def test_mask_phone_numbers_handles_none(self):
        self.assertEqual(mask_phone_numbers(None), "")
        self.assertEqual(mask_phone_numbers("普通文本"), "普通文本")

    def test_chunked(self):
        self.assertEqual([list(g) for g in chunked([1, 2, 3, 4, 5], 2)], [[1, 2], [3, 4], [5]])


class PromptTest(unittest.TestCase):
    def test_labels_contract(self):
        self.assertEqual(len(LABELS), 28)
        self.assertEqual(LABELS[0], "短秒挂机")

    def test_all_prompts_render(self):
        self.assertIn("对话A", REJECTION_REASON_PROMPT.render(seat_text="对话A", user_text="对话B"))
        self.assertIn("标准", LABEL_RETARGET_PROMPT.render(output_labels="标准", input_label="自由"))
        self.assertIn("理由", PRODUCT_OPT_PART_PROMPT.render(input_str="理由"))
        self.assertIn("建议", PRODUCT_OPT_SUM_PROMPT.render(sum_str="建议"))


class SettingsTest(unittest.TestCase):
    def test_path_contract(self):
        s = Settings()
        self.assertEqual(s.input_filename(DATE_STR), "F0917420261201000000.csv")
        self.assertEqual(s.csv_filename(DATE_STR), "WA023320261201000000.csv")
        self.assertEqual(s.txt_filename(DATE_STR, "193000"), "WA023520261201193000.txt")
        self.assertEqual(s.date_prefix(DATE_STR), "20261201")

    def test_from_env(self):
        s = Settings.from_env({"RR_UPDATE_HOUR": "21", "RR_MODEL_KEY": "dummy"})
        self.assertEqual(s.update_hour, 21)
        self.assertEqual(s.model.api_key, "dummy")


class SchedulerTest(unittest.TestCase):
    def test_next_run_delay(self):
        self.assertEqual(next_run_delay(datetime(2026, 12, 1, 18, 0), 19), 3600.0)
        self.assertEqual(next_run_delay(datetime(2026, 12, 1, 19, 30), 19), 0.0)


class AnalyzerTest(unittest.TestCase):
    def test_writes_headerless_details_and_retargets(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            settings.ensure_directories()
            with settings.input_path(DATE_STR).open("w", encoding="utf-8") as f:
                f.write("13800000001\t用户说不需要\t客服推销套餐\t修复\t26112511191288520846748\t1396081\n")
                f.write("13800000002\t用户说太贵\t客服推销宽带\t修复\t26112309014779720833869\t1402802\n")
                f.write("13800000003\t用户说再想想\t客服推销FTTR\tFTTR\t26112611145305820827588\t1393667\n")

            outcome = asyncio.run(DialogueAnalyzer(FakeClient(), settings).run(DATE_STR))

            self.assertEqual(outcome.business_types, frozenset({"修复", "FTTR"}))
            df = pd.read_csv(outcome.csv_path, sep="\t", header=None, dtype=str)
            self.assertEqual(df.shape, (3, 8))
            self.assertEqual(df.iloc[0, 0], "13800000001")  # 手机号透传，第一行为数据、无表头
            self.assertEqual(df.iloc[0, 1], "用户说不需要")
            self.assertTrue((df.iloc[:, 4] == "表示流量够用").all())  # 拒绝原因，label_idx=2 映射
            self.assertEqual(df.iloc[0, 5], "修复")                  # 业务类型取第 4 个输入列
            self.assertEqual(df.iloc[0, 6], "26112511191288520846748")  # 日期
            self.assertEqual(df.iloc[0, 7], "1396081")                 # 策略id

    def test_detail_file_has_no_header_row(self):
        """回归：单条分析产物首行必须是记录，不能是列名行。"""
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            settings.ensure_directories()
            with settings.input_path(DATE_STR).open("w", encoding="utf-8") as f:
                f.write("13800000001\t用户说不需要\t客服推销套餐\t修复\t26112511191288520846748\t1396081\n")
                f.write("13800000002\t用户说太贵\t客服推销宽带\t修复\t26112309014779720833869\t1402802\n")

            outcome = asyncio.run(DialogueAnalyzer(FakeClient(), settings).run(DATE_STR))

            lines = outcome.csv_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)                       # 2 条记录，没有额外的表头行
            self.assertNotEqual(lines[0], "\t".join(AnalysisResult.COLUMNS))
            self.assertTrue(lines[0].startswith("13800000001\t"))
            df = pd.read_csv(outcome.csv_path, sep="\t", header=None, dtype=str)
            self.assertEqual(df.shape, (2, 8))

    def test_no_detail_file_when_input_is_empty(self):
        """没有记录时不预创建空文件，下游按「文件不存在」兜底。"""
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            settings.ensure_directories()
            settings.input_path(DATE_STR).write_text("", encoding="utf-8")

            outcome = asyncio.run(DialogueAnalyzer(FakeClient(), settings).run(DATE_STR))

            self.assertFalse(outcome.csv_path.exists())
            self.assertEqual(outcome.business_types, frozenset())
            df = BusinessSummarizer._read_details(outcome.csv_path)
            self.assertTrue(df.empty)

    def test_rerun_overwrites_instead_of_appending(self):
        """同日重跑不留旧数据，也不产生表头行。"""
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            settings.ensure_directories()
            with settings.input_path(DATE_STR).open("w", encoding="utf-8") as f:
                f.write("13800000001\t用户说不需要\t客服推销套餐\t修复\t2611\t1\n")

            for _ in range(2):
                outcome = asyncio.run(DialogueAnalyzer(FakeClient(), settings).run(DATE_STR))

            lines = outcome.csv_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 1)
            self.assertTrue(lines[0].startswith("13800000001\t"))

    def test_quoted_field_round_trips(self):
        """字段内含引号/制表符时，csv.writer 的 quoting 与下游 read_csv 能往返。"""
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            settings.ensure_directories()
            with settings.input_path(DATE_STR).open("w", encoding="utf-8", newline="") as f:
                writer = csv.writer(f, delimiter="\t", lineterminator="\n")
                writer.writerow(["13800000001", '用户说"不需要"', "客服\t对话", "修复", "2611", "1"])

            outcome = asyncio.run(DialogueAnalyzer(FakeClient(), settings).run(DATE_STR))

            df = pd.read_csv(
                outcome.csv_path, sep="\t", header=None,
                names=list(AnalysisResult.COLUMNS), dtype=str, keep_default_na=False,
            )
            self.assertEqual(df.shape, (1, 8))
            self.assertEqual(df.loc[0, "用户对话"], '用户说"不需要"')
            self.assertEqual(df.loc[0, "客服对话"], "客服\t对话")


class InputLayoutTest(unittest.TestCase):
    """输入文件列数变化：4 / 6 / 8 列都映射到规范列，空值标记归一化为空串。"""

    def test_six_columns_current_input(self):
        raw = pd.DataFrame([
            ["13800000001", "用户说不需要", r"\N", "套餐升档",
             "26112511191288520846748", "1396081"],
        ])
        df = normalize_input_chunk(raw)
        self.assertEqual(df.loc[0, "业务类型"], "套餐升档")
        self.assertEqual(df.loc[0, "日期"], "26112511191288520846748")
        self.assertEqual(df.loc[0, "策略id"], "1396081")
        self.assertEqual(df.loc[0, "客服对话"], "")

    def test_four_columns_legacy(self):
        df = normalize_input_chunk(pd.DataFrame([
            ["13800000001", "用户说不需要", "客服推销套餐", "修复"],
        ]))
        self.assertEqual(df.loc[0, "业务类型"], "修复")
        self.assertEqual(df.loc[0, "日期"], "")
        self.assertEqual(df.loc[0, "策略id"], "")

    def test_eight_columns_with_prefilled_slots(self):
        df = normalize_input_chunk(pd.DataFrame([
            ["13800000001", "用户说不需要", "客服推销套餐", "过程", "原因",
             "流量包", "26112309014779720833869", "busi_1110"],
        ]))
        self.assertEqual(df.loc[0, "业务类型"], "流量包")
        self.assertEqual(df.loc[0, "日期"], "26112309014779720833869")
        self.assertEqual(df.loc[0, "策略id"], "busi_1110")

    def test_unsupported_column_count_raises(self):
        with self.assertRaises(ValueError):
            normalize_input_chunk(pd.DataFrame([["a", "b", "c"]]))


class StreamingIOTest(unittest.TestCase):
    """标准库 csv 流式读取 + 惰性分批，替代 pandas 分块读取。"""

    def test_batched_is_lazy_and_unbounded(self):
        consumed: list[int] = []

        def source():
            for index in range(5):
                consumed.append(index)
                yield index

        batches = batched(source(), 2)
        self.assertEqual(consumed, [])                    # 尚未消费，元素一个都没读
        self.assertEqual(next(batches), [0, 1])
        self.assertEqual(consumed, [0, 1])
        self.assertEqual(list(batches), [[2, 3], [4]])
        with self.assertRaises(ValueError):
            list(batched([], 0))

    def test_normalize_input_row_layouts(self):
        row = ["13800000001", "用户说不需要", r"\N", "套餐升档", "2611", "1396081"]
        record = normalize_input_row(row)
        self.assertEqual(record.phone, "13800000001")
        self.assertEqual(record.seat_text, "")            # \N 归一化
        self.assertEqual(record.business_type, "套餐升档")
        self.assertEqual(record.strategy_id, "1396081")

        legacy = normalize_input_row(["1", "用户", "客服", " 修复 "])
        self.assertEqual(legacy.business_type, "修复")    # strip
        self.assertEqual(legacy.date_value, "")

        upstream = normalize_input_row(
            ["1", "用户", "客服", "过程", "原因", "流量包", "2612", "busi_1110"]
        )
        self.assertEqual(upstream.business_type, "流量包")
        self.assertEqual(upstream.strategy_id, "busi_1110")

        with self.assertRaises(ValueError):
            normalize_input_row(["a", "b", "c"])

    def test_iter_input_batches_skips_blank_lines_and_streams(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "input.csv"
            path.write_text(
                "13800000001\t用户A\t客服A\t修复\t2611\t1\n"
                "\n"
                "13800000002\t用户B\t客服B\tFTTR\t2612\t2\n"
                "13800000003\t用户C\t客服C\t修复\t2613\t3\n",
                encoding="utf-8",
            )
            batches = list(iter_input_batches(path, 2))
            self.assertEqual([len(batch) for batch in batches], [2, 1])
            self.assertEqual(batches[0][0].phone, "13800000001")
            self.assertEqual(batches[-1][0].business_type, "修复")

    def test_chunked_still_works_for_sequences(self):
        """汇总侧仍用 chunked，行为不受新增 batched 影响。"""
        self.assertEqual([list(g) for g in chunked([1, 2, 3, 4, 5], 2)], [[1, 2], [3, 4], [5]])


class SummarizerTest(unittest.TestCase):
    def test_empty_business_does_not_crash(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            settings.ensure_directories()
            csv_path = settings.csv_path(DATE_STR)
            # 空输入时阶段一不生成明细文件，阶段二按「文件不存在」兜底
            self.assertFalse(csv_path.exists())
            repo = FakeRepository()

            paths = asyncio.run(
                BusinessSummarizer(FakeClient(), settings, repo).run(
                    DATE_STR, csv_path, frozenset({"修复"})
                )
            )

            self.assertEqual(len(paths), 1)
            content = paths[0].read_text(encoding="utf-8")
            self.assertTrue(content.startswith("20261201\t修复\t"))
            self.assertIn("（当日无数据）", content)
            self.assertEqual(len(repo.saved), 1)
            self.assertEqual(repo.saved[0].number, 0)
            self.assertFalse(settings.ndjson_path(DATE_STR, paths[0].stem[-6:]).exists())

    def test_legacy_zero_byte_detail_file_is_tolerated(self):
        """历史遗留的 0 字节明细文件仍按空表读取，列名契约不变。"""
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "WA0233.csv"
            csv_path.write_text("", encoding="utf-8")
            df = BusinessSummarizer._read_details(csv_path)
            self.assertTrue(df.empty)
            self.assertEqual(tuple(df.columns), AnalysisResult.COLUMNS)


class FakeSftp:
    def __init__(self) -> None:
        self.uploaded: list[str] = []

    def fetch(self, date_str: str) -> bool:
        return True

    def upload_daily_outputs(self, date_str: str) -> None:
        self.uploaded.append(date_str)


class PipelineTest(unittest.TestCase):
    def test_full_pipeline_offline(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(Path(tmp))
            settings.ensure_directories()
            with settings.input_path(DATE_STR).open("w", encoding="utf-8") as f:
                for index in range(3):
                    f.write(
                        f"1380000000{index}\t用户说不需要\t客服推销套餐\t修复\t"
                        f"2611251119128852084674{index}\t139608{index}\n"
                    )

            client, sftp, repo = FakeClient(), FakeSftp(), FakeRepository()
            result = asyncio.run(
                Pipeline(settings, client, sftp, repo).run(DATE_STR)
            )

            self.assertEqual(result.csv_path, settings.csv_path(DATE_STR))
            self.assertEqual(len(result.txt_paths), 1)
            content = result.txt_paths[0].read_text(encoding="utf-8")
            self.assertTrue(content.startswith("20261201\t修复\t"))
            self.assertIn("表示流量够用", content)   # 占比段落
            self.assertIn("建议A", content)           # 归纳后的建议
            self.assertIn("AB_product_opt_part", [name for name, _ in client.calls])
            self.assertIn("AB_product_opt_sum", [name for name, _ in client.calls])
            self.assertEqual(len(repo.saved), 1)
            self.assertEqual(repo.saved[0].number, 3)
            self.assertEqual(sftp.uploaded, [DATE_STR])

            stamp = result.txt_paths[0].stem[-6:]
            ndjson = settings.ndjson_path(DATE_STR, stamp)
            self.assertTrue(ndjson.exists())
            self.assertEqual(len(ndjson.read_text(encoding="utf-8").splitlines()), 2)


class DotenvTest(unittest.TestCase):
    def test_parse_env_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / ".env"
            path.write_text(
                "# 注释行\n\n"
                "RR_A=plain\n"
                'export RR_B="quoted value"\n'
                "RR_C='single'\n"
                "RR_D=http://host:23471/v1/chat/completions\n"
                "RR_E=RejRea@666\n"
                "RR_F=a=b=c\n"
                "RR_G=pass#word\n"
                "这行没有等号\n",
                encoding="utf-8",
            )
            parsed = parse_env_file(path)
            self.assertEqual(len(parsed), 7)
            self.assertEqual(parsed["RR_A"], "plain")
            self.assertEqual(parsed["RR_B"], "quoted value")
            self.assertEqual(parsed["RR_C"], "single")
            self.assertEqual(parsed["RR_D"], "http://host:23471/v1/chat/completions")
            self.assertEqual(parsed["RR_E"], "RejRea@666")
            self.assertEqual(parsed["RR_F"], "a=b=c")
            self.assertEqual(parsed["RR_G"], "pass#word")

    def test_process_env_takes_precedence(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / ".env"
            path.write_text("RR_A=from-file\nRR_B=from-file\n", encoding="utf-8")
            with patch.dict(os.environ, {"RR_A": "from-process"}, clear=True):
                applied = apply_env_file(path)
                self.assertEqual(os.environ["RR_A"], "from-process")
                self.assertEqual(os.environ["RR_B"], "from-file")
                self.assertEqual(applied, ["RR_B"])

    def test_shipped_env_passes_validation(self):
        with patch.dict(os.environ, {}, clear=True):
            keys = apply_env_file()
            self.assertIn("RR_MODEL_KEY", keys)
            settings = Settings.from_env()
            settings.validate()  # 缺项会抛 ConfigurationError
            self.assertEqual(settings.update_hour, 19)
            self.assertEqual(settings.sftp.port, 22)
            self.assertEqual(settings.mysql.port, 16308)
            self.assertEqual(settings.model.name, "BIGDATA-YX-JT-75B")
            self.assertEqual(settings.max_concurrency, 8)
            self.assertEqual(settings.model.tpm_limit, 100000)
            self.assertFalse(hasattr(settings, "rate_limit_seconds"))


class FakeClock:
    """可推进的单调时钟，让限流器测试不需要真实等待。"""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now += max(seconds, 0.0)
        await asyncio.sleep(0)


class FakeResponse:
    def __init__(self, status: int, payload: dict, headers: dict | None = None) -> None:
        self.status = status
        self._payload = payload
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info) -> None:
        return None

    def raise_for_status(self) -> None:
        return None

    async def json(self) -> dict:
        return self._payload


class FakeSession:
    def __init__(self, responses) -> None:
        self._responses = list(responses)
        self.calls = 0
        self.closed = False

    def post(self, url, json, headers):  # noqa: A002 - 与 aiohttp 接口对齐
        self.calls += 1
        return self._responses.pop(0)

    async def close(self) -> None:
        self.closed = True


class TPMLimiterTest(unittest.TestCase):
    def test_window_blocks_only_until_oldest_expires(self):
        clock = FakeClock()
        limiter = TPMLimiter(tpm_limit=100, safety_ratio=1.0, clock=clock, sleeper=clock.sleep)

        async def scenario():
            await limiter.acquire(60)
            clock.now = 1.0
            await limiter.acquire(30)
            self.assertEqual(clock.now, 1.0)          # 额度够，零等待
            await asyncio.wait_for(limiter.acquire(20), timeout=1)
            return await limiter.stats()

        stats = asyncio.run(scenario())
        self.assertGreaterEqual(clock.now, 60.0)      # 只等到最早那批过期
        self.assertEqual(stats["used"], 50)           # 30(未过期) + 20(新预约)

    def test_settle_refunds_overestimate(self):
        clock = FakeClock()
        limiter = TPMLimiter(tpm_limit=100, safety_ratio=1.0, clock=clock, sleeper=clock.sleep)

        async def scenario():
            ticket = await limiter.acquire(80)
            await limiter.settle(ticket, 10)          # 真实只用了 10
            await limiter.acquire(90)                  # 10 + 90 = 100，应零等待
            return await limiter.stats()

        stats = asyncio.run(scenario())
        self.assertEqual(clock.now, 0.0)
        self.assertEqual(stats["used"], 100)

    def test_penalize_and_estimate(self):
        clock = FakeClock()
        limiter = TPMLimiter(tpm_limit=100, safety_ratio=1.0, clock=clock, sleeper=clock.sleep)

        async def scenario():
            await limiter.penalize(50)
            await asyncio.wait_for(limiter.acquire(60), timeout=1)
            return await limiter.stats()

        stats = asyncio.run(scenario())
        self.assertGreaterEqual(clock.now, 60.0)
        self.assertEqual(stats["used"], 60)
        self.assertEqual(
            estimate_tokens("a" * 10, "b" * 10, tokens_per_char=1.0, reserve_output_tokens=100),
            120,
        )

    def test_model_client_settles_usage_and_retries_429(self):
        settings = ModelSettings(
            tpm_limit=100000,
            tpm_safety_ratio=1.0,
            tokens_per_char=1.0,
            reserve_output_tokens=0,
            max_429_retries=2,
            retry_429_base_seconds=0.0,
        )
        client = ModelClient(settings)
        client._session = FakeSession([
            FakeResponse(429, {}, {"Retry-After": "0"}),
            FakeResponse(200, {
                "choices": [{"message": {"content": "OK"}}],
                "usage": {"total_tokens": 321},
            }),
        ])

        async def scenario():
            text = await client.complete(REJECTION_REASON_PROMPT, "用户输入")
            return text, await client.limiter.stats(), client._session.calls

        text, stats, calls = asyncio.run(scenario())
        self.assertEqual(text, "OK")
        self.assertEqual(calls, 2)
        estimated = estimate_tokens(
            REJECTION_REASON_PROMPT.system, "用户输入",
            tokens_per_char=1.0, reserve_output_tokens=0,
        )
        # 429 惩罚事件仍在窗口内 + 成功请求按真实 usage 结算
        self.assertEqual(stats["used"], 321 + estimated)


if __name__ == "__main__":
    unittest.main(verbosity=2)
