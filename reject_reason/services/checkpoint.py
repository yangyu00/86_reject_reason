"""阶段一 SQLite checkpoint。

- 已完成行持久化 → 同日重跑跳过模型调用，不重复花钱；
- 失败行带 attempts → 有限补跑，且不阻塞部分交付；
- ``ORDER BY row_no`` 流式物化 WA0233 → 内存恒定，与输入顺序一致；
- 开启 WAL + synchronous=NORMAL，并把「成功 + 失败」合并成一次事务提交；
- 缓存本轮待处理行的原始 6 列，补跑直接从库里取，不再回头重读输入文件。
"""

from __future__ import annotations

import csv
import json
import logging
import os
import sqlite3
from dataclasses import asdict
from pathlib import Path
from typing import Iterator

from ..models import DialogueRecord

logger = logging.getLogger(__name__)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS stage1_rows (
    row_no   INTEGER PRIMARY KEY,
    status   TEXT NOT NULL,
    payload  TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    error    TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS stage1_input (
    row_no  INTEGER PRIMARY KEY,
    payload TEXT NOT NULL
);
"""

_INSERT_DONE = """
INSERT INTO stage1_rows(row_no, status, payload, attempts, error)
VALUES(?, 'done', ?, 0, '')
ON CONFLICT(row_no) DO UPDATE SET
    status='done', payload=excluded.payload, error=''
"""

_INSERT_FAILED = """
INSERT INTO stage1_rows(row_no, status, payload, attempts, error)
VALUES(?, 'failed', '', 1, ?)
ON CONFLICT(row_no) DO UPDATE SET
    status='failed',
    attempts=stage1_rows.attempts + 1,
    error=excluded.error
WHERE stage1_rows.status != 'done'
"""

# 输入行缓存的批量落盘阈值：够大以减少事务次数，又不会让异常中断丢太多。
_INPUT_FLUSH_EVERY = 1000
# 单次 IN 查询的行数上限（SQLite 变量上限保护）。
_INPUT_QUERY_BATCH = 400


class Stage1Checkpoint:
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path))
        # 与汇总库一致：WAL 允许读写并发，NORMAL 避免每批一次 fsync。
        self._db.execute("PRAGMA journal_mode = WAL")
        self._db.execute("PRAGMA synchronous = NORMAL")
        self._db.execute("PRAGMA busy_timeout = 30000")
        self._db.executescript(_SCHEMA)
        self._db.commit()
        self._input_buffer: list[tuple[int, str]] = []

    def close(self) -> None:
        self.flush_input()
        self._db.close()

    def __enter__(self) -> "Stage1Checkpoint":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    # ---- 本轮输入行缓存（让补跑不再回读输入文件） ----
    def cache_input(self, row_no: int, record: DialogueRecord) -> None:
        self._input_buffer.append(
            (row_no, json.dumps(asdict(record), ensure_ascii=False))
        )
        if len(self._input_buffer) >= _INPUT_FLUSH_EVERY:
            self.flush_input()

    def flush_input(self) -> int:
        if not self._input_buffer:
            return 0
        rows, self._input_buffer = self._input_buffer, []
        self._db.executemany(
            "INSERT OR REPLACE INTO stage1_input(row_no, payload) VALUES(?, ?)", rows
        )
        self._db.commit()
        return len(rows)

    def cached_input_rows(self, row_nos: set[int]) -> dict[int, DialogueRecord]:
        """按行号取回原始记录；缺行由调用方跳过，不抛错。

        分批查询，避免一次拼接十万级占位符触发 SQLite 变量上限。
        """
        if not row_nos:
            return {}
        found: dict[int, DialogueRecord] = {}
        ordered = sorted(row_nos)
        for offset in range(0, len(ordered), _INPUT_QUERY_BATCH):
            chunk = ordered[offset : offset + _INPUT_QUERY_BATCH]
            placeholders = ",".join("?" for _ in chunk)
            sql = (
                "SELECT row_no, payload FROM stage1_input "
                f"WHERE row_no IN ({placeholders})"
            )
            for row_no, payload in self._db.execute(sql, tuple(chunk)):
                try:
                    found[row_no] = DialogueRecord(**json.loads(payload))
                except (json.JSONDecodeError, TypeError, ValueError):
                    logger.warning("忽略无法解析的缓存输入行: row_no=%s", row_no)
        return found

    # ---- 结果落盘：成功与失败合并为一次事务 ----
    def mark_batch(
        self,
        done: dict[int, tuple] | None = None,
        failed: dict[int, str] | None = None,
    ) -> int:
        """一次事务写完本批的 done + failed，只 commit 一次。"""
        done = done or {}
        failed = failed or {}
        if not done and not failed:
            return 0
        with self._db:
            if done:
                self._db.executemany(
                    _INSERT_DONE,
                    [
                        (row_no, json.dumps(list(row), ensure_ascii=False))
                        for row_no, row in done.items()
                    ],
                )
                # 已完成行的原始输入不再需要：重跑靠 done 状态跳过模型，
                # 只有未完成行才要留着供补跑。及时释放可让单日 checkpoint
                # 不随输入文件大小线性膨胀。
                self._db.executemany(
                    "DELETE FROM stage1_input WHERE row_no = ?",
                    [(row_no,) for row_no in done],
                )
            if failed:
                self._db.executemany(
                    _INSERT_FAILED,
                    [(row_no, error) for row_no, error in failed.items()],
                )
        return len(done) + len(failed)

    def mark_done(self, rows: dict[int, tuple]) -> int:
        """保留单参数接口（离线测试与老调用方）。"""
        return self.mark_batch(done=rows)

    def mark_failed(self, failures: dict[int, str]) -> int:
        """保留单参数接口（离线测试与老调用方）。"""
        return self.mark_batch(failed=failures)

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
        """按 row_no 流式写出 WA0233（无表头、\\t 分隔、8 列），返回行数与业务类型。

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
