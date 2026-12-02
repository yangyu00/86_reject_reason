"""阶段一 SQLite checkpoint：顺序物化、空输入、失败/成功覆盖、跨轮续跑。"""

from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from reject_reason.services.checkpoint import Stage1Checkpoint


def row(no: int) -> tuple[str, ...]:
    return (
        f"1380000{no:04d}", "用户对话", "客服对话", f"分析过程{no}",
        "短秒挂机", "流量包", f"date{no}", f"sid{no}",
    )


class CheckpointTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.db_path = self.root / "output" / ".state" / "stage1_20261201.db"
        self.csv_path = self.root / "output" / "WA023320261201000000.csv"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _read_csv(self) -> list[list[str]]:
        with self.csv_path.open("r", encoding="utf-8", newline="") as file:
            return [r for r in csv.reader(file, delimiter="\t") if r]

    def test_materialize_is_ordered_eight_columns_no_header(self):
        with Stage1Checkpoint(self.db_path) as store:
            store.mark_done({3: row(3), 1: row(1), 2: row(2)})
            count, business = store.materialize(self.csv_path)
        self.assertEqual(count, 3)
        self.assertEqual(business, {"流量包"})
        rows = self._read_csv()
        self.assertEqual([r[0] for r in rows], ["13800000001", "13800000002", "13800000003"])
        self.assertTrue(all(len(r) == 8 for r in rows))
        self.assertEqual(rows[0][0], "13800000001")  # 首行不是表头

    def test_zero_rows_produces_no_file(self):
        with Stage1Checkpoint(self.db_path) as store:
            count, business = store.materialize(self.csv_path)
        self.assertEqual(count, 0)
        self.assertEqual(business, set())
        self.assertFalse(self.csv_path.exists())

    def test_failed_then_done_and_counts(self):
        with Stage1Checkpoint(self.db_path) as store:
            store.mark_failed({1: "timeout", 2: "429"})
            self.assertEqual(store.failed_row_nos(), [1, 2])
            self.assertEqual(store.counts().get("failed"), 2)
            store.mark_done({1: row(1)})
            self.assertEqual(store.done_row_nos(), {1})
            self.assertEqual(store.failed_row_nos(), [2])
            store.mark_failed({1: "should_not_override_done"})
            self.assertEqual(store.done_row_nos(), {1})
            self.assertNotIn(1, store.failed_row_nos())

    def test_done_rows_survive_reopen(self):
        with Stage1Checkpoint(self.db_path) as store:
            store.mark_done({0: row(0), 1: row(1)})
        with Stage1Checkpoint(self.db_path) as store:
            self.assertEqual(store.done_row_nos(), {0, 1})
            count, _ = store.materialize(self.csv_path)
        self.assertEqual(count, 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
