"""保留期清理：本地输入 / 产物 / 状态文件 + SFTP 远端，只保留最近 N 天。

安全边界：
- 只处理匹配项目命名契约的文件（F0917 / WA0233 / WA0235 / MIDDLE_ / FAILED_ / WA0233_）；
- 日期从文件名里解析，解析不出来、当天、未来的文件一律不动；
- 不递归、不删目录、不删远端目录本身；
- 支持 dry-run，远端清理可整体开关。
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from ..settings import Settings

if TYPE_CHECKING:
    from .sftp_client import SftpGateway

logger = logging.getLogger(__name__)

_INPUT_RE = re.compile(r"^F09174(\d{8})\d{6}\.csv$")
_OUTPUT_RE = re.compile(r"^(?:WA0233|WA0235|MIDDLE_)(\d{8})\d{6}\.(?:csv|txt|ndjson)$")
_STATE_RE = re.compile(r"^(?:FAILED_|WA0233_)(\d{8})\.(?:jsonl|ndjson)$")


def file_date(name: str, kind: str) -> date | None:
    pattern = {"input": _INPUT_RE, "output": _OUTPUT_RE, "state": _STATE_RE}[kind]
    match = pattern.match(name)
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), "%Y%m%d").date()
    except ValueError:
        return None


@dataclass(frozen=True)
class RetentionPolicy:
    settings: Settings
    sftp: "SftpGateway | None" = None

    def cleanup(self, today: date | None = None) -> dict[str, int]:
        today = today or datetime.now().date()
        cutoff = today - timedelta(days=max(1, self.settings.retention_days))
        dry_run = self.settings.retention_dry_run
        stats = {"local_input": 0, "local_output": 0, "local_state": 0,
                 "remote_input": 0, "remote_output": 0}

        areas = (
            ("local_input", "input", self.settings.local_input_dir),
            ("local_output", "output", self.settings.local_output_dir),
            ("local_state", "state", self.settings.state_dir),
        )
        for key, kind, directory in areas:
            if not directory.exists():
                continue
            for path in sorted(directory.iterdir()):
                if not path.is_file():
                    continue
                stamp = file_date(path.name, kind)
                if stamp is None or stamp >= cutoff:
                    continue
                stats[key] += 1
                if dry_run:
                    logger.info("[dry-run] 将删除 %s", path)
                    continue
                try:
                    path.unlink()
                    logger.info("保留期清理: 删除 %s", path)
                except OSError as exc:
                    logger.warning("保留期清理: 删除 %s 失败: %s", path, exc)

        if self.settings.remote_retention_enabled and self.sftp is not None:
            prune = getattr(self.sftp, "prune_remote", None)
            if prune is not None:
                stats.update(prune(cutoff, dry_run))

        logger.info(
            "保留期清理完成（保留 %d 天，截止 %s，dry_run=%s）: %s",
            self.settings.retention_days, cutoff, dry_run, stats,
        )
        return stats
