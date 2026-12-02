"""阶段一失败队列：落盘 JSONL，可跨轮次续跑，直到文件清空。

只有「模型返回失败且重试耗尽」的条目才进队列；成功条目写入进度文件。
队列清空 = 当日明细完整，可以生成 WA0233 并回传；队列非空 = 不回传。
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Iterable

from ..models import DialogueRecord

logger = logging.getLogger(__name__)

STAGE_REASON = "reason"
STAGE_RETARGET = "retarget"


@dataclass
class FailureItem:
    row_no: int
    record: dict
    stage: str = STAGE_REASON
    reject_reason: str = ""
    analytical_process: str = ""
    attempts: int = 0
    last_error: str = ""
    created_at: str = field(default_factory=lambda: datetime.now().isoformat(timespec="seconds"))

    @classmethod
    def from_record(cls, row_no: int, record: DialogueRecord, **kwargs) -> "FailureItem":
        return cls(row_no=row_no, record=asdict(record), **kwargs)

    def dialogue_record(self) -> DialogueRecord:
        return DialogueRecord(**self.record)

    def to_line(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False)

    @classmethod
    def from_line(cls, line: str) -> "FailureItem | None":
        try:
            payload = json.loads(line)
            known = set(cls.__dataclass_fields__)
            return cls(**{key: value for key, value in payload.items() if key in known})
        except (json.JSONDecodeError, TypeError, ValueError):
            return None


class FailureQueue:
    """按 row_no 去重的失败文件；空队列直接删除文件。"""

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> dict[int, FailureItem]:
        items: dict[int, FailureItem] = {}
        if not self.path.exists():
            return items
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            item = FailureItem.from_line(line)
            if item is None:
                logger.warning("忽略无法解析的失败记录行: %s", line[:120])
                continue
            items[item.row_no] = item
        return items

    def save(self, items: Iterable[FailureItem]) -> int:
        rows = sorted(items, key=lambda item: item.row_no)
        if not rows:
            self.path.unlink(missing_ok=True)
            return 0
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle, tmp = tempfile.mkstemp(prefix=".fail-", dir=str(self.path.parent))
        try:
            with os.fdopen(handle, "w", encoding="utf-8") as file:
                for item in rows:
                    file.write(item.to_line() + "\n")
            os.replace(tmp, self.path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
        return len(rows)

    def count(self) -> int:
        return len(self.load())
