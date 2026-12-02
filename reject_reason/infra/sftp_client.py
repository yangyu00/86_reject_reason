"""SFTP 取数与回传。同步实现，由上层用 asyncio.to_thread 调用。

重构要点：
- 远端每天只生成一个待处理文件：按「当天日期 + F0917 命名契约」发现，不再硬编码
  ``000000`` 后缀，精确文件名仍优先命中；
- 回传拆成 WA0233（阶段一结束立即回传）与 WA0235（阶段二结束回传）两次；
- 取数先落 .part 再原子替换，回传先传 .tmp 再 rename，下游不会读到半文件。
"""

from __future__ import annotations

import logging
import os
import posixpath
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from typing import Iterator

import paramiko

from ..settings import Settings
from .retention import file_date

logger = logging.getLogger(__name__)

_INPUT_NAME_RE = re.compile(r"^F09174(\d{8})(\d{6})\.csv$")


def select_daily_input(names: list[str], day: str, exact_name: str) -> str | None:
    """从远端目录条目里挑出当天唯一待处理文件（纯函数，便于离线测试）。

    优先精确名；否则取所有 ``F09174{day}HHMMSS.csv`` 中按文件名排序的最后一个，
    并对「本应只有一个却出现多个」的情况告警。
    """
    if exact_name in names:
        return exact_name
    candidates = [
        name for name in names
        if (match := _INPUT_NAME_RE.match(name)) and match.group(1) == day
    ]
    if not candidates:
        return None
    candidates.sort()
    if len(candidates) > 1:
        logger.warning(
            "远端当天匹配到 %d 个待处理文件（约定每天仅一个），取最后一个: %s",
            len(candidates), ", ".join(candidates),
        )
    return candidates[-1]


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

    @contextmanager
    def _open(self) -> Iterator[paramiko.SFTPClient]:
        ssh = self._connect()
        try:
            sftp = ssh.open_sftp()
            try:
                yield sftp
            finally:
                sftp.close()
        finally:
            ssh.close()

    # ---- 取数 ----
    def discover_daily_input(self, date_str: str) -> str | None:
        """返回远端当日待处理文件路径；不存在返回 None。"""
        settings = self.settings
        exact = posixpath.basename(settings.remote_input_path(date_str))
        try:
            with self._open() as sftp:
                names = [attr.filename for attr in sftp.listdir_attr(settings.remote_input_dir)]
        except (IOError, OSError, paramiko.SSHException) as exc:
            logger.warning("远端输入目录不可读 %s: %s", settings.remote_input_dir, exc)
            return None
        chosen = select_daily_input(names, settings.date_prefix(date_str), exact)
        if chosen is None:
            return None
        return posixpath.join(settings.remote_input_dir, chosen)

    def fetch_daily(self, date_str: str) -> bool:
        """拉取当日唯一待处理文件到 ``inbox/F09174{date_str}.csv``。"""
        settings = self.settings
        local_path = settings.input_path(date_str)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        part_path = local_path.with_name(local_path.name + ".part")
        try:
            with self._open() as sftp:
                exact = posixpath.basename(settings.remote_input_path(date_str))
                try:
                    names = [
                        attr.filename
                        for attr in sftp.listdir_attr(settings.remote_input_dir)
                    ]
                except (IOError, OSError) as exc:
                    logger.warning("远端输入目录不可读 %s: %s", settings.remote_input_dir, exc)
                    return False
                chosen = select_daily_input(names, settings.date_prefix(date_str), exact)
                if chosen is None:
                    logger.info("[%s] 远端尚无当日待处理文件", date_str)
                    return False
                remote_path = posixpath.join(settings.remote_input_dir, chosen)
                logger.info("发现当日待处理文件: %s", remote_path)
                sftp.get(remote_path, str(part_path))
            os.replace(part_path, local_path)
        except (OSError, IOError, paramiko.SSHException) as exc:
            logger.warning("SFTP 取数失败: %s", exc)
            part_path.unlink(missing_ok=True)
            return False
        # sftp.get 失败时可能留下空文件，必须二次校验大小
        return local_path.exists() and local_path.stat().st_size > 0

    # 兼容旧调用名
    fetch = fetch_daily

    # ---- 回传 ----
    def upload_detail(self, date_str: str) -> int:
        """阶段一结束：立即回传 WA0233。"""
        csv_path = self.settings.csv_path(date_str)
        return self._upload([csv_path])

    def upload_summaries(self, date_str: str, include_detail: bool = False) -> int:
        """阶段二结束：回传当日全部 WA0235；必要时补传之前失败的 WA0233。"""
        settings = self.settings
        txt_paths = sorted(
            path
            for path in settings.local_output_dir.glob(
                f"{settings.output_txt_prefix}{settings.date_prefix(date_str)}*.txt"
            )
            if path.is_file()
        )
        paths = ([settings.csv_path(date_str)] if include_detail else []) + list(txt_paths)
        return self._upload(paths)

    def _upload(self, paths: list) -> int:
        settings = self.settings
        existing = [path for path in paths if path.is_file()]
        if not existing:
            logger.warning("无输出文件可回传")
            return 0
        with self._open() as sftp:
            for path in existing:
                remote_path = posixpath.join(settings.remote_output_dir, path.name)
                tmp_remote = remote_path + ".tmp"
                sftp.put(str(path), tmp_remote)
                try:
                    sftp.remove(remote_path)  # 允许覆盖同日重跑的旧产物
                except IOError:
                    pass
                sftp.rename(tmp_remote, remote_path)
                logger.info("回传完成: %s → %s", path.name, remote_path)
        return len(existing)

    # ---- 保留期清理 ----
    def prune_remote(self, cutoff: date, dry_run: bool = False) -> dict[str, int]:
        stats = {"remote_input": 0, "remote_output": 0}
        areas = (
            ("remote_input", "input", self.settings.remote_input_dir),
            ("remote_output", "output", self.settings.remote_output_dir),
        )
        with self._open() as sftp:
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
        return stats
