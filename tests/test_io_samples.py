"""用 io_samples/ 两份样例做对照核验（离线）。

上游标准：F0917420261201000000.csv，6 列制表符分隔、无表头 TSV；
输出标准：WA023320261201000000.csv，8 列制表符分隔、无表头 TSV。
"""

from __future__ import annotations

import unittest
from pathlib import Path

import pandas as pd

from reject_reason.models import INPUT_COLUMNS, AnalysisResult
from reject_reason.services.analyzer import normalize_input_row
from reject_reason.settings import DEFAULT_BUSINESS_TYPES

ROOT = Path(__file__).resolve().parent.parent
INPUT_SAMPLE = ROOT / "io_samples" / "F0917420261201000000.csv"
OUTPUT_SAMPLE = ROOT / "io_samples" / "WA023320261201000000.csv"


def read_input_sample() -> pd.DataFrame:
    """按 F0917 上游标准逐行归一化，组装成 6 列规范表。"""
    raw = pd.read_csv(INPUT_SAMPLE, sep="\t", header=None, dtype=str, keep_default_na=False)
    records = [normalize_input_row(row) for row in raw.itertuples(index=False, name=None)]
    return pd.DataFrame(
        [
            (
                record.phone, record.user_text, record.seat_text,
                record.business_type, record.date_value, record.strategy_id,
            )
            for record in records
        ],
        columns=list(INPUT_COLUMNS),
    )


def read_output_sample() -> pd.DataFrame:
    # WA0233 输出为无表头 8 列，必须按位置读取并显式命名；
    # 若用默认 header='infer'，第一条记录会被误当成表头（10 行变 9 行）。
    return pd.read_csv(
        OUTPUT_SAMPLE,
        sep="\t",
        header=None,
        names=list(AnalysisResult.COLUMNS),
        dtype=str,
        keep_default_na=False,
    )


class IoSamplesTest(unittest.TestCase):
    def test_input_sample_is_the_six_column_standard(self):
        self.assertTrue(INPUT_SAMPLE.is_file(), "缺少 io_samples/F0917420261201000000.csv")
        self.assertEqual(INPUT_SAMPLE.suffix, ".csv")
        # 后缀是 .csv，但必须按制表符解析；若误用逗号分隔会解析成 1 列
        raw = pd.read_csv(INPUT_SAMPLE, sep="\t", header=None, dtype=str, keep_default_na=False)
        self.assertEqual(raw.shape, (10, len(INPUT_COLUMNS)))  # 无表头、6 列、10 条记录

        df = read_input_sample()
        self.assertEqual(tuple(df.columns), INPUT_COLUMNS)
        self.assertEqual(df.loc[0, "手机号"], "18769794521")
        self.assertEqual(df.loc[0, "业务类型"], "升档融权益")
        self.assertEqual(df.loc[0, "日期"], "26112511191288520846748")
        self.assertEqual(df.loc[0, "策略id"], "1396081")
        self.assertEqual(df.loc[0, "客服对话"], "")  # \N 已归一化
        self.assertEqual(df.loc[9, "手机号"], "19558697087")

    def test_input_business_types_and_strategy_ids(self):
        df = read_input_sample()
        self.assertEqual(
            set(df["业务类型"]),
            {"升档融权益", "流量包", "中高端风险修复", "套餐升档"},
        )
        self.assertTrue(set(df["业务类型"]) <= set(DEFAULT_BUSINESS_TYPES))
        self.assertIn("busi_1110", set(df["策略id"]))
        self.assertIn("busi_1111", set(df["策略id"]))

    def test_output_sample_has_no_header_row(self):
        lines = OUTPUT_SAMPLE.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 10)  # 10 条记录，没有额外的表头行
        self.assertNotEqual(lines[0], "\t".join(AnalysisResult.COLUMNS))
        self.assertEqual(lines[0].split("\t")[0], "18769794521")

    def test_output_sample_columns_and_rows(self):
        self.assertTrue(OUTPUT_SAMPLE.is_file(), "缺少 io_samples/WA023320261201000000.csv")
        df = read_output_sample()
        self.assertEqual(df.shape, (10, 8))
        self.assertEqual(tuple(df.columns), AnalysisResult.COLUMNS)

    def test_output_sample_transparent_fields_match_input(self):
        """手机号 / 业务类型 / 日期 / 策略id 逐行与输入样例一致。"""
        src = read_input_sample()
        out = read_output_sample()
        for column in ("手机号", "业务类型", "日期", "策略id"):
            self.assertEqual(out[column].tolist(), src[column].tolist(), column)

    def test_output_sample_has_analysis_and_masked_dialogue(self):
        df = read_output_sample()
        self.assertTrue((df["拒绝原因"] != "").all())
        # 首行客服对话为 \N、无有效对话，分析过程为空，与截图一致
        self.assertEqual(df.loc[0, "分析过程"], "")
        self.assertTrue((df.loc[1:, "分析过程"] != "").all())
        # 对话文本做过号码脱敏
        self.assertIn("****", df.loc[1, "客服对话"] + df.loc[2, "客服对话"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
