"""一键启动：把查询 API（server）与常驻每日调度作为两个独立进程同时拉起。

父进程只做进程看护，不参与业务：

- 继承父进程已加载 ``.env`` 的 ``os.environ``，两个子进程各自按自身模式做配置校验
  （server 只要求 3 项 ``RR_MODEL_*``，调度要求完整凭据），互不影响；
- 任一子进程退出，或父进程收到 ``SIGINT`` / ``SIGTERM``，立即终止其余子进程后退出，
  避免容器里留下孤儿常驻进程；
- 子进程 stdout / stderr 直接继承父进程，容器日志中两个角色的输出都可见。

两个进程共享同一份 ``output/results.db``（WAL + busy_timeout），与 README 第 11 节
描述的读侧 / 写侧部署口径一致。
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import time
from typing import Sequence

logger = logging.getLogger(__name__)

SERVER_ROLE = "server"
SCHEDULER_ROLE = "scheduler"
POLL_INTERVAL_SECONDS = 0.2
TERMINATE_TIMEOUT_SECONDS = 5.0


def build_child_commands(
    host: str,
    port: int,
    log_level: str = "INFO",
    extra_args: Sequence[str] = (),
) -> dict[str, list[str]]:
    """构造两个子进程的启动命令（纯函数，便于测试与审阅）。

    ``extra_args`` 用于透传 ``--env-file`` / ``--no-env-file``，保证子进程与父进程
    读取同一份配置，不会在父进程声明忽略 .env 后被子进程重新加载。
    """
    common = [
        sys.executable,
        "-m",
        "reject_reason",
        "--log-level",
        log_level,
        *extra_args,
    ]
    return {
        SERVER_ROLE: [*common, "--serve", "--host", host, "--port", str(port)],
        SCHEDULER_ROLE: [*common],
    }


def _terminate(proc: subprocess.Popen) -> None:
    """温和终止子进程，超时后强杀；已退出的直接跳过。"""
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=TERMINATE_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=TERMINATE_TIMEOUT_SECONDS)


def run_all(
    host: str,
    port: int,
    log_level: str = "INFO",
    extra_args: Sequence[str] = (),
) -> int:
    """同时启动 server + 常驻每日调度，返回给 ``main()`` 作为进程退出码。"""
    commands = build_child_commands(host, port, log_level, extra_args)
    env = os.environ.copy()
    children: dict[str, subprocess.Popen] = {}
    for role, cmd in commands.items():
        logger.info("启动 %s 进程: %s", role, " ".join(cmd))
        children[role] = subprocess.Popen(cmd, env=env)
    for role, proc in children.items():
        logger.info("%s 进程已启动 pid=%d", role, proc.pid)

    stopping: dict[str, int | None] = {"signal": None}

    def _on_signal(signum, _frame) -> None:
        stopping["signal"] = signum
        for proc in children.values():
            if proc.poll() is None:
                proc.send_signal(signum)

    old_handlers: dict[int, object] = {}
    for sig in (signal.SIGINT, signal.SIGTERM):
        old_handlers[sig] = signal.signal(sig, _on_signal)

    exit_code = 0
    try:
        while True:
            if stopping["signal"] is not None:
                logger.info("收到信号 %s，正在停止两个子进程", stopping["signal"])
                break
            exited = [role for role, proc in children.items() if proc.poll() is not None]
            if exited:
                role = exited[0]
                code = children[role].returncode
                logger.warning(
                    "%s 进程已退出（code=%s），联动停止 %s 进程",
                    role,
                    code,
                    "其余" if len(children) > 1 else "另一个",
                )
                exit_code = code if code else 0
                break
            time.sleep(POLL_INTERVAL_SECONDS)
    finally:
        for proc in children.values():
            _terminate(proc)
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)  # type: ignore[arg-type]

    logger.info("server 与常驻每日调度均已停止")
    return exit_code
