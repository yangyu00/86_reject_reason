"""本地 SQLite 汇总库：建表写入、默认路径、单条失败隔离、无外部库凭据校验（离线）。"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from reject_reason.infra.sqlite_repository import ResultRepository
from reject_reason.models import SummaryRecord
from reject_reason.settings import PROJECT_ROOT, Settings


class SqliteRepositoryTest(unittest.TestCase):
    def test_save_all_creates_table_and_writes_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "output" / "results.db"
            repo = ResultRepository(db)
            records = [
                SummaryRecord("20261201", "流量包", 3, "建议正文A"),
                SummaryRecord("20261201", "套餐升档", 5, "建议正文B"),
            ]
            self.assertEqual(repo.save_all(records), 2)
            self.assertEqual(repo.save_all([]), 0)
            repo.save_all([SummaryRecord("20261202", "FTTR", 1, "建议正文C")])
            with sqlite3.connect(db) as conn:
                rows = conn.execute(
                    'SELECT "date", "type", "number", "text" FROM "daily_rejection_summary" ORDER BY "id"'
                ).fetchall()
            self.assertEqual(
                rows,
                [
                    ("20261201", "流量包", 3, "建议正文A"),
                    ("20261201", "套餐升档", 5, "建议正文B"),
                    ("20261202", "FTTR", 1, "建议正文C"),
                ],
            )

    def test_single_failure_does_not_block_other_businesses(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "results.db"
            bad = SummaryRecord("20261201", None, 1, "非法业务类型")  # type: ignore[arg-type]
            good = SummaryRecord("20261201", "流量包", 2, "正常")
            self.assertEqual(ResultRepository(db).save_all([bad, good]), 1)
            with sqlite3.connect(db) as conn:
                rows = conn.execute('SELECT "type" FROM "daily_rejection_summary"').fetchall()
            self.assertEqual(rows, [("流量包",)])

    def test_default_sqlite_path_follows_output_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = replace(Settings(), local_output_dir=Path(tmp) / "output")
            self.assertEqual(settings.sqlite_path, Path(tmp) / "output" / "results.db")

    def test_explicit_relative_path_is_anchored_to_project_root(self):
        settings = Settings.from_env({"RR_SQLITE_DB_PATH": "data/results.db"})
        self.assertEqual(settings.sqlite_path, PROJECT_ROOT / "data" / "results.db")

    def test_validate_needs_no_database_credentials(self):
        env = {
            "RR_SFTP_HOST": "sftp-host",
            "RR_SFTP_USER": "user",
            "RR_SFTP_PASSWORD": "pwd",
            "RR_MODEL_NAME": "model",
            "RR_MODEL_BASE_URL": "http://model/v1/chat/completions",
            "RR_MODEL_KEY": "key",
        }
        settings = Settings.from_env(env)
        settings.validate(strict=True)  # 6 项外部凭据，不要求外部数据库配置
        self.assertEqual(settings.sqlite_path, settings.local_output_dir / "results.db")


if __name__ == "__main__":
    unittest.main(verbosity=2)
