"""保留期清理：本地 inbox / 产物 / checkpoint + SFTP 远端，只保留最近 N 天。

安全边界：只处理匹配项目命名契约的文件；日期从文件名解析，解析不出、当天、
未来、临时文件一律不动；不递归、不删目录；支持 dry-run 与远端开关。
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING

from ..settings import Settings
from .sqlite_repository import ResultRepository

if TYPE_CHECKING:
    from .sftp_client import SftpGateway

logger = logging.getLogger(__name__)

_INPUT_RE = re.compile(r"^F09174(\d{8})\d{6}\.csv$")
_OUTPUT_RE = re.compile(r"^(?:WA0233|WA0235)(\d{8})\d{6}\.(?:csv|txt)$")
_STATE_RE = re.compile(r"^stage1_(\d{8})\.db$")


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
        stats = {
            "local_input": 0, "local_output": 0, "local_state": 0,
            "local_sqlite": 0, "remote_input": 0, "remote_output": 0,
        }

        areas = (
            ("local_input", "input", self.settings.local_input_dir),
            ("local_output", "output", self.settings.local_output_dir),
            ("local_state", "state", self.settings.state_dir),
        )
        for key, kind, directory in areas:
            if not directory.exists():
                continue
            for path in sorted(directory.iterdir()):
                if not path.is_file() or path.name.endswith((".tmp", ".part")):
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

        # 汇总库文件不会匹配上面的文件名正则，需按库内 date 单独清理，避免无限增长
        try:
            cutoff_str = cutoff.strftime("%Y%m%d")
            stats["local_sqlite"] = ResultRepository(
                self.settings.sqlite_path
            ).prune(cutoff_str, dry_run)
            if dry_run:
                logger.info(
                    "[dry-run] 将删除 ABtext 中早于 %s 的 %d 行",
                    cutoff_str, stats["local_sqlite"],
                )
            elif stats["local_sqlite"]:
                logger.info("保留期清理: ABtext 删除 %d 行", stats["local_sqlite"])
        except Exception:
            logger.exception("保留期清理: 本地 SQLite 清理失败")

        if self.settings.remote_retention_enabled and self.sftp is not None:
            stats.update(self.sftp.prune_remote(cutoff, dry_run))

        logger.info(
            "保留期清理完成（保留 %d 天，截止 %s，dry_run=%s）: %s",
            self.settings.retention_days, cutoff, dry_run, stats,
        )
        return stats
