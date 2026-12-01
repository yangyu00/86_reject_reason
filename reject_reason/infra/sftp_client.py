"""SFTP 取数与回传。同步实现，由上层用 asyncio.to_thread 调用，避免阻塞事件循环。"""

from __future__ import annotations

import logging
import posixpath
from dataclasses import dataclass

import paramiko

from ..settings import Settings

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
        try:
            ssh = self._connect()
            try:
                sftp = ssh.open_sftp()
                try:
                    sftp.stat(remote_path)
                    sftp.get(remote_path, str(local_path))
                finally:
                    sftp.close()
            finally:
                ssh.close()
        except (OSError, IOError, paramiko.SSHException) as exc:
            logger.warning("SFTP 取数失败 %s: %s", remote_path, exc)
            return False
        # sftp.get 失败时可能在本地留下空文件，因此必须二次校验大小
        return local_path.exists() and local_path.stat().st_size > 0

    def upload_daily_outputs(self, date_str: str) -> None:
        """回传明细 CSV + 当日全部汇总 TXT。"""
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
                    sftp.put(str(path), remote_path)
                    logger.info("回传完成: %s → %s", path.name, remote_path)
            finally:
                sftp.close()
        finally:
            ssh.close()
