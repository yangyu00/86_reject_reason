"""SFTP 取数与回传。同步实现，由上层用 asyncio.to_thread 调用，避免阻塞事件循环。

优化：
- 取数先落 .part 再原子替换，避免半文件被当成当日输入；
- 回传先传 .tmp 再 rename，下游不会读到写了一半的文件；
- prune_remote 按文件名日期清理超过保留期的远端文件（只认项目命名契约）。
"""

from __future__ import annotations

import logging
import os
import posixpath
from dataclasses import dataclass
from datetime import date

import paramiko

from ..settings import Settings
from .retention import file_date

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SftpGateway:
    settings: Settings

    def _connect(self) -> paramiko.SSHClient:
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(
            self.settings.sftp.host,
            self.settings.sftp.port,
            self.settings.sftp.username,
            self.settings.sftp.password,
        )
        return ssh

    def fetch(self, date_str: str) -> bool:
        """拉取当日输入文件；返回本地文件是否可用（存在且非空）。"""
        local_path = self.settings.input_path(date_str)
        remote_path = self.settings.remote_input_path(date_str)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        part_path = local_path.with_name(local_path.name + ".part")
        try:
            ssh = self._connect()
            try:
                sftp = ssh.open_sftp()
                try:
                    sftp.stat(remote_path)
                    sftp.get(remote_path, str(part_path))
                    os.replace(part_path, local_path)
                finally:
                    sftp.close()
            finally:
                ssh.close()
        except (OSError, IOError, paramiko.SSHException) as exc:
            logger.warning("SFTP 取数失败 %s: %s", remote_path, exc)
            part_path.unlink(missing_ok=True)
            return False
        # sftp.get 失败时可能在本地留下空文件，因此必须二次校验大小
        return local_path.exists() and local_path.stat().st_size > 0

    def upload_daily_outputs(self, date_str: str) -> None:
        """回传明细 CSV + 当日全部汇总 TXT（原子 rename，避免半文件）。"""
        settings = self.settings
        csv_path = settings.csv_path(date_str)
        txt_paths = sorted(
            path
            for path in settings.local_output_dir.glob(
                f"{settings.output_txt_prefix}{settings.date_prefix(date_str)}*.txt"
            )
            if path.is_file()
        )
        paths = [csv_path, *txt_paths]
        if not any(path.exists() for path in paths):
            logger.warning("[%s] 无输出文件可回传", date_str)
            return

        ssh = self._connect()
        try:
            sftp = ssh.open_sftp()
            try:
                for path in paths:
                    if not path.exists():
                        continue
                    remote_path = posixpath.join(settings.remote_output_dir, path.name)
                    tmp_remote = remote_path + ".tmp"
                    sftp.put(str(path), tmp_remote)
                    try:
                        sftp.remove(remote_path)  # 允许覆盖同日重跑的旧产物
                    except IOError:
                        pass
                    sftp.rename(tmp_remote, remote_path)
                    logger.info("回传完成: %s → %s", path.name, remote_path)
            finally:
                sftp.close()
        finally:
            ssh.close()

    def prune_remote(self, cutoff: date, dry_run: bool = False) -> dict[str, int]:
        """清理远端超过保留期的输入/输出文件；返回各目录删除计数。"""
        stats = {"remote_input": 0, "remote_output": 0}
        areas = (
            ("remote_input", "input", self.settings.remote_input_dir),
            ("remote_output", "output", self.settings.remote_output_dir),
        )
        ssh = self._connect()
        try:
            sftp = ssh.open_sftp()
            try:
                for key, kind, directory in areas:
                    try:
                        entries = sftp.listdir_attr(directory)
                    except IOError as exc:
                        logger.warning("远端目录不可读 %s: %s", directory, exc)
                        continue
                    for attr in entries:
                        stamp = file_date(attr.filename, kind)
                        if stamp is None or stamp >= cutoff:
                            continue
                        remote_path = posixpath.join(directory, attr.filename)
                        stats[key] += 1
                        if dry_run:
                            logger.info("[dry-run] 将删除远端 %s", remote_path)
                            continue
                        try:
                            sftp.remove(remote_path)
                            logger.info("远端保留期清理: 删除 %s", remote_path)
                        except IOError as exc:
                            logger.warning("远端保留期清理: 删除 %s 失败: %s", remote_path, exc)
            finally:
                sftp.close()
        finally:
            ssh.close()
        return stats
