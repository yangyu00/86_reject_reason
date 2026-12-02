"""阶段一 SQLite checkpoint：替代旧的「进度 ndjson + 失败 jsonl + 内存大字典」。

为什么换：10 万条明细若全部常驻内存再排序物化，内存与故障恢复都不可控。
SQLite 用标准库即可做到：
- 已完成行持久化 → 同日重跑跳过模型调用，不重复花钱；
- 失败行带 attempts → 有限补跑，且不阻塞部分交付；
- ``ORDER BY row_no`` 流式物化 WA0233 → 内存恒定，与输入顺序一致。
"""

from __future__ import annotations

import csv
import json
import logging
import os
import sqlite3
from pathlib import Path
from typing import Iterator

logger = logging.getLogger(__name__)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS stage1_rows (
    row_no   INTEGER PRIMARY KEY,
    status   TEXT NOT NULL,
    payload  TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    error    TEXT NOT NULL DEFAULT ''
)
"""


class Stage1Checkpoint:
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path))
        self._db.execute(_SCHEMA)
        self._db.commit()

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "Stage1Checkpoint":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def mark_done(self, rows: dict[int, tuple]) -> int:
        if not rows:
            return 0
        self._db.executemany(
            """
            INSERT INTO stage1_rows(row_no, status, payload, attempts, error)
            VALUES(?, 'done', ?, 0, '')
            ON CONFLICT(row_no) DO UPDATE SET
                status='done', payload=excluded.payload, error=''
            """,
            [
                (row_no, json.dumps(list(row), ensure_ascii=False))
                for row_no, row in rows.items()
            ],
        )
        self._db.commit()
        return len(rows)

    def mark_failed(self, failures: dict[int, str]) -> int:
        if not failures:
            return 0
        self._db.executemany(
            """
            INSERT INTO stage1_rows(row_no, status, payload, attempts, error)
            VALUES(?, 'failed', '', 1, ?)
            ON CONFLICT(row_no) DO UPDATE SET
                status='failed',
                attempts=stage1_rows.attempts + 1,
                error=excluded.error
            WHERE stage1_rows.status != 'done'
            """,
            [(row_no, error) for row_no, error in failures.items()],
        )
        self._db.commit()
        return len(failures)

    def done_row_nos(self) -> set[int]:
        return {
            row[0]
            for row in self._db.execute("SELECT row_no FROM stage1_rows WHERE status='done'")
        }

    def failed_row_nos(self, max_attempts: int | None = None) -> list[int]:
        sql = "SELECT row_no FROM stage1_rows WHERE status='failed'"
        params: list = []
        if max_attempts is not None:
            sql += " AND attempts < ?"
            params.append(max_attempts)
        sql += " ORDER BY row_no"
        return [row[0] for row in self._db.execute(sql, params)]

    def counts(self) -> dict[str, int]:
        result = {"done": 0, "failed": 0}
        for status, count in self._db.execute(
            "SELECT status, COUNT(*) FROM stage1_rows GROUP BY status"
        ):
            result[status] = count
        return result

    def iter_done_rows(self) -> Iterator[tuple[int, tuple]]:
        cursor = self._db.execute(
            "SELECT row_no, payload FROM stage1_rows WHERE status='done' ORDER BY row_no"
        )
        for row_no, payload in cursor:
            try:
                yield row_no, tuple(json.loads(payload))
            except (json.JSONDecodeError, TypeError, ValueError):
                logger.warning("忽略无法解析的 checkpoint 行: row_no=%s", row_no)

    def materialize(self, csv_path: Path) -> tuple[int, set[str]]:
        """按 row_no 流式写出 WA0233（无表头、\t 分隔、8 列），返回行数与业务类型。

        0 条时不生成文件，也不留 0 字节占位；先写 .tmp 再原子替换。
        """
        tmp = csv_path.with_name(csv_path.name + ".tmp")
        count = 0
        business_types: set[str] = set()
        with tmp.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file, delimiter="\t", lineterminator="\n")
            for _, row in self.iter_done_rows():
                writer.writerow(row)
                count += 1
                if len(row) >= 6:
                    business_types.add(row[5])
        if count == 0:
            tmp.unlink(missing_ok=True)
            csv_path.unlink(missing_ok=True)
            return 0, set()
        os.replace(tmp, csv_path)
        return count, business_types
