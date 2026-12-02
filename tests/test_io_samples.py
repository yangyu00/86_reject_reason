"""用 io_samples/ 目录里的输入样例与明细输出样例做对照核验（离线）。

输入样例后缀为 .csv（项目旧版为 .AVL），但内容始终是制表符 \t 分隔的 TSV，
不是逗号分隔的 CSV；下面所有 read_csv 都必须显式带 sep="\\t"。
"""

from __future__ import annotations

import unittest
from pathlib import Path

import pandas as pd

from reject_reason.models import AnalysisResult
from reject_reason.services.analyzer import normalize_input_chunk
from reject_reason.settings import DEFAULT_BUSINESS_TYPES

ROOT = Path(__file__).resolve().parent.parent
INPUT_SAMPLE = ROOT / "io_samples" / "F0917420261201000000.csv"
OUTPUT_SAMPLE = ROOT / "io_samples" / "WA023320261201000000.csv"


def read_input_sample() -> pd.DataFrame:
    return normalize_input_chunk(
        pd.read_csv(INPUT_SAMPLE, sep="\t", header=None, dtype=str, keep_default_na=False)
    )


def read_output_sample() -> pd.DataFrame:
    # 单条分析明细为无表头 8 列，必须按位置读取并显式命名；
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
    def test_input_sample_matches_new_input_contract(self):
        self.assertTrue(INPUT_SAMPLE.is_file(), "缺少 io_samples/F0917420261201000000.csv")
        self.assertEqual(INPUT_SAMPLE.suffix, ".csv")  # 旧版为 .AVL；后缀变了，分隔符没变
        # 后缀是 .csv，但必须按制表符解析；若误用逗号分隔会解析成 1 列
        raw = pd.read_csv(INPUT_SAMPLE, sep="\t", header=None, dtype=str, keep_default_na=False)
        self.assertEqual(raw.shape, (10, 6))  # 无表头、6 列、10 条记录

        df = read_input_sample()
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
