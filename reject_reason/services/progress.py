"""阶段一逐行结果进度文件：按 row_no 累积，最终按序物化 WA0233。

进度文件与失败文件配套，保证「补跑成功的行」仍落在输入顺序上，
且同日重跑不会重复调用模型、不会追加重复明细。
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

logger = logging.getLogger(__name__)


class ProgressStore:
    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> dict[int, tuple[str, ...]]:
        done: dict[int, tuple[str, ...]] = {}
        if not self.path.exists():
            return done
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
                done[int(payload["row_no"])] = tuple(str(value) for value in payload["row"])
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                logger.warning("忽略无法解析的进度行: %s", line[:120])
        return done

    def append(self, rows: dict[int, tuple[str, ...]]) -> None:
        if not rows:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as file:
            for row_no in sorted(rows):
                file.write(
                    json.dumps({"row_no": row_no, "row": list(rows[row_no])}, ensure_ascii=False) + "\n"
                )

    def clear(self) -> None:
        self.path.unlink(missing_ok=True)
