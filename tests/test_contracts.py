"""数据契约 / io_samples 三份样例 / 纯函数回归（离线，标准库实现）。"""

from __future__ import annotations

import csv
import unittest
from collections import Counter
from pathlib import Path

from reject_reason.api.parsing import stats_str2dict
from reject_reason.infra.sftp_client import select_daily_input
from reject_reason.models import INPUT_COLUMNS, AnalysisResult
from reject_reason.prompts import LABELS, align_label
from reject_reason.services.analyzer import iter_input_records, normalize_input_row
from reject_reason.services.summarizer import BusinessSummarizer
from reject_reason.settings import DEFAULT_BUSINESS_TYPES, Settings

ROOT = Path(__file__).resolve().parent.parent
INPUT_SAMPLE = ROOT / "io_samples" / "F0917420261201000000.csv"
OUTPUT_SAMPLE = ROOT / "io_samples" / "WA023320261201000000.csv"
SUMMARY_SAMPLE = ROOT / "io_samples" / "WA023520261122042929.txt"


def read_tsv(path: Path) -> list[list[str]]:
    with path.open("r", encoding="utf-8", newline="") as file:
        return [row for row in csv.reader(file, delimiter="\t") if row]


class InputContractTest(unittest.TestCase):
    def test_six_column_standard_and_null_normalization(self):
        rows = read_tsv(INPUT_SAMPLE)
        self.assertEqual(len(rows), 10)
        self.assertTrue(all(len(row) == len(INPUT_COLUMNS) == 6 for row in rows))
        records = list(iter_input_records(INPUT_SAMPLE))
        self.assertEqual(records[0].phone, "18769794521")
        self.assertEqual(records[0].business_type, "升档融权益")
        self.assertEqual(records[0].date_value, "26112511191288520846748")
        self.assertEqual(records[0].strategy_id, "1396081")
        self.assertEqual(records[0].seat_text, "")  # \N 已归一化
        self.assertEqual(records[9].phone, "19558697087")

    def test_business_types_are_in_whitelist(self):
        records = list(iter_input_records(INPUT_SAMPLE))
        self.assertEqual(
            {record.business_type for record in records},
            {"升档融权益", "流量包", "中高端风险修复", "套餐升档"},
        )
        self.assertTrue(
            {record.business_type for record in records} <= set(DEFAULT_BUSINESS_TYPES)
        )

    def test_wrong_column_count_rejected(self):
        with self.assertRaises(ValueError):
            normalize_input_row(["a", "b", "c"])


class Wa0233ContractTest(unittest.TestCase):
    def test_no_header_eight_columns_and_transparent_fields(self):
        lines = OUTPUT_SAMPLE.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 10)
        self.assertNotEqual(lines[0], "\t".join(AnalysisResult.COLUMNS))
        out = read_tsv(OUTPUT_SAMPLE)
        src = read_tsv(INPUT_SAMPLE)
        self.assertTrue(all(len(row) == 8 for row in out))
        # 输出 8 列：0 手机号 / 5 业务类型 / 6 日期 / 7 策略id
        # 对应输入 6 列：0 / 3 / 4 / 5
        for out_col, src_col in ((0, 0), (5, 3), (6, 4), (7, 5)):
            self.assertEqual(
                [row[out_col] for row in out],
                [row[src_col] for row in src],
            )
        self.assertTrue(all(row[4] for row in out))  # 拒绝原因非空
        self.assertIn("****", out[1][2] + out[2][2])  # 对话已脱敏

    def test_default_directories(self):
        settings = Settings()
        self.assertEqual(settings.local_output_dir.name, "output")
        self.assertEqual(settings.local_input_dir.name, "inbox")
        self.assertEqual(settings.state_dir, settings.local_output_dir / ".state")


class Wa0235SampleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.raw = SUMMARY_SAMPLE.read_bytes()
        cls.text = cls.raw.decode("utf-8")
        cls.lines = cls.text.splitlines()
        cls.sep = cls.lines.index("=" * 80)

    def test_filename_contract(self):
        self.assertRegex(SUMMARY_SAMPLE.name, r"^WA0235\d{14}\.txt$")

    def test_prefix_fixed_width_descending_and_sum(self):
        """分布块契约以当前样例为 golden。

        基准宽度取自样例首行（101 = 标签区 60 + 1 空格 + 百分比区 40）。
        样例由维护方手动维护，个别行的**行尾填充空格**可能被编辑器裁剪
        （本样例第 12 行宽 83），因此宽度契约是「不超过基准、左侧结构完整」，
        而不是强求每行都恰好 101；标签 / 分隔 / 行尾百分比的解析口径不变。
        """
        prefix = "20261122\tFTTR\t"
        self.assertTrue(self.lines[0].startswith(prefix))
        first = self.lines[0].removeprefix(prefix)
        base_width = len(first)
        self.assertEqual(base_width, 101)
        self.assertEqual(first[:60].rstrip(), "表示新换机")
        self.assertEqual(first[61:].strip(), "53.92%")
        rows = [first] + self.lines[1 : self.sep - 2]
        percents = []
        for row in rows:
            self.assertGreater(len(row), 61, "至少要有 60 字符标签区 + 分隔 + 百分比")
            self.assertLessEqual(len(row), base_width, "不得超过样例基准宽度")
            self.assertIn(row[:60].rstrip(), LABELS)
            self.assertRegex(row[61:].strip(), r"^\d+\.\d{2}%$")
            percents.append(float(row[61:].strip().removesuffix("%")))
        self.assertEqual(percents, sorted(percents, reverse=True))
        self.assertAlmostEqual(sum(percents), 100.0, places=1)

    def test_sample_distribution_parses_back_to_percentages(self):
        """以当前样例为 golden：读侧能从真实分布块（含被裁剪行尾的行）还原占比。"""
        prefix = "20261122\tFTTR\t"
        distribution_lines = (
            [self.lines[0].removeprefix(prefix)] + self.lines[1 : self.sep - 2]
        )
        parsed = stats_str2dict("\n".join(distribution_lines))
        self.assertIn("表示手机/宽带老人在用", parsed)  # 83 字符的那一行
        self.assertAlmostEqual(sum(parsed.values()), 100.0, places=1)

    def test_separator_suggestion_and_no_trailing_newline(self):
        self.assertEqual(self.lines[self.sep - 2], "")
        self.assertEqual(self.lines[self.sep - 1], "")
        self.assertEqual(self.lines[self.sep + 1], "")
        self.assertEqual(self.lines[self.sep + 2], "### 综合优化建议")
        self.assertFalse(self.raw.endswith(b"\n"))

    def test_distribution_formatter_matches_sample(self):
        produced = BusinessSummarizer._distribution(
            Counter({"短秒挂机": 2, "表示流量够用": 1})
        ).splitlines()[0]
        sample = self.lines[0].removeprefix("20261122\tFTTR\t")
        self.assertEqual(len(produced), len(sample))
        self.assertEqual(produced[:60].rstrip(), "短秒挂机")
        self.assertEqual(produced[61:].strip(), "66.67%")
        self.assertEqual(produced[60], " ")

    def test_empty_business_writes_placeholder(self):
        text = BusinessSummarizer._distribution(Counter())
        self.assertTrue(text.startswith("（当日无数据）\n"))


class PureFunctionTest(unittest.TestCase):
    def test_align_label_by_index_text_and_fallback(self):
        self.assertEqual(align_label("", 2), "表示流量够用")
        self.assertEqual(align_label("表示流量够用", None), "表示流量够用")
        self.assertEqual(align_label("客户说价格太贵不划算", 0), "表示价格太贵不划算/不合适")
        self.assertEqual(align_label("完全无法归类的自由文本", 99), LABELS[0])
        self.assertEqual(align_label("", 0), LABELS[0])

    def test_select_daily_input(self):
        exact = "F0917420261201000000.csv"
        self.assertEqual(select_daily_input([exact], "20261201", exact), exact)
        self.assertEqual(
            select_daily_input(
                ["readme.txt", "F0917420261201093045.csv", "F0917420261130000000.csv"],
                "20261201", exact,
            ),
            "F0917420261201093045.csv",
        )
        self.assertIsNone(select_daily_input(["F0917420261130000000.csv"], "20261201", exact))

    def test_allocate_stamps_are_unique_without_sleep(self):
        stamps = BusinessSummarizer._allocate_stamps(50)
        self.assertEqual(len(stamps), 50)
        self.assertEqual(len(set(stamps)), 50)
        self.assertTrue(all(len(stamp) == 6 for stamp in stamps))


if __name__ == "__main__":
    unittest.main(verbosity=2)
