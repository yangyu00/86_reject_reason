"""汇总结果本地 SQLite 仓储：写侧入库 + 读侧查询共用同一张 ``daily_rejection_summary`` 表。

sqlite3 为 Python 标准库，无需安装驱动或配置主机 / 账号；库文件默认落在
``output/results.db``，可通过 ``RR_SQLITE_DB_PATH`` 指定。

开启 WAL，使查询 API 进程与每日调度进程可同时读写同一文件而互不阻塞。
"""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass
from pathlib import Path

from ..models import SummaryRecord

logger = logging.getLogger(__name__)

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS "daily_rejection_summary" (
    "id" INTEGER PRIMARY KEY AUTOINCREMENT,
    "date" TEXT NOT NULL,
    "type" TEXT NOT NULL,
    "number" INTEGER NOT NULL,
    "text" TEXT NOT NULL
)
"""

CREATE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS "idx_daily_rejection_summary_date_type" ON "daily_rejection_summary" ("date", "type")
"""

INSERT_SQL = (
    'INSERT INTO "daily_rejection_summary" ("date", "type", "number", "text") VALUES (?, ?, ?, ?)'
)


@dataclass(frozen=True)
class ResultRepository:
    path: Path
    timeout: float = 30.0

    def _connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.path), timeout=self.timeout)
        conn.execute("PRAGMA busy_timeout = 30000")
        return conn

    @staticmethod
    def _initialize(conn: sqlite3.Connection) -> None:
        """幂等建表 + 开启 WAL。"""
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute(CREATE_TABLE_SQL)
        conn.execute(CREATE_INDEX_SQL)
        conn.commit()

    def ensure_schema(self) -> None:
        conn = self._connect()
        try:
            self._initialize(conn)
        finally:
            conn.close()

    def save_all(self, records: list[SummaryRecord]) -> int:
        """一次连接写完当日全部业务的汇总；返回成功写入条数。"""
        if not records:
            return 0
        conn = self._connect()
        written = 0
        try:
            self._initialize(conn)
            for record in records:
                try:
                    conn.execute(
                        INSERT_SQL,
                        (record.date, record.business_type, record.number, record.text),
                    )
                    conn.commit()
                    written += 1
                    logger.info(
                        "本地 SQLite 入库成功: %s / %s / %s 条 -> %s",
                        record.date, record.business_type, record.number, self.path,
                    )
                except sqlite3.Error:
                    conn.rollback()
                    logger.exception(
                        "本地 SQLite 入库失败，跳过该业务: %s / %s",
                        record.date, record.business_type,
                    )
        finally:
            conn.close()
        return written

    # ---- 读侧：查询 API 使用 ----
    def query_summaries(
        self, recall_date: str, retrieval_type: str | None = None
    ) -> list[tuple[str, int, str]]:
        """按日期（8 位 YYYYMMDD）取汇总行；表不存在时返回空列表而非抛错。"""
        conn = self._connect()
        try:
            if retrieval_type is None:
                sql = 'SELECT "type", "number", "text" FROM "daily_rejection_summary" WHERE "date" = ? ORDER BY "type"'
                params: tuple = (recall_date,)
            else:
                sql = (
                    'SELECT "type", "number", "text" FROM "daily_rejection_summary" '
                    'WHERE "date" = ? AND "type" = ? ORDER BY "type"'
                )
                params = (recall_date, retrieval_type)
            try:
                return [
                    (str(row[0]), int(row[1]), str(row[2]))
                    for row in conn.execute(sql, params).fetchall()
                ]
            except sqlite3.OperationalError as exc:
                if "no such table" in str(exc).lower():
                    logger.info("daily_rejection_summary 表尚未创建（写侧还未跑过），返回空结果")
                    return []
                raise
        finally:
            conn.close()

    def count_rows(self) -> int:
        conn = self._connect()
        try:
            row = conn.execute('SELECT COUNT(*) FROM "daily_rejection_summary"').fetchone()
            return int(row[0]) if row else 0
        except sqlite3.OperationalError:
            return 0
        finally:
            conn.close()

    def prune(self, cutoff_date: str, dry_run: bool = False) -> int:
        """按库内 ``date`` 删除过期的汇总行；dry_run 只统计不删。"""
        conn = self._connect()
        try:
            if dry_run:
                row = conn.execute(
                    'SELECT COUNT(*) FROM "daily_rejection_summary" WHERE "date" < ?', (cutoff_date,)
                ).fetchone()
                return int(row[0]) if row else 0
            cursor = conn.execute(
                'DELETE FROM "daily_rejection_summary" WHERE "date" < ?', (cutoff_date,)
            )
            conn.commit()
            return max(cursor.rowcount, 0)
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc).lower():
                return 0
            raise
        finally:
            conn.close()
