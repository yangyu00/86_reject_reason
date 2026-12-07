"""调度抢占信号：到点无条件终止上一轮任务。

每日触发点（``RR_UPDATE_HOUR`` 指定的小时）到达时，DailyScheduler 会 cancel 上一轮的 asyncio.Task：

- 模型调用走纯 async（aiohttp），能立刻响应取消；
- SFTP / SQLite 走 ``asyncio.to_thread``，已进入线程池的同步 IO 无法被强制杀掉。

因此在所有同步 IO 的边界前放置 ``check_abort()``，让被抢占的轮次不再启动
新的下载 / 落盘 / 回传，把孤儿线程的副作用降到最低。信号按轮次独立创建，
旧轮的中止状态不会串到新轮。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field


class TaskAborted(RuntimeError):
    """当前调度轮次已被下一个每日触发点抢占，不应继续产出或回传。"""


@dataclass
class AbortSignal:
    _event: asyncio.Event = field(default_factory=asyncio.Event)
    reason: str = ""

    def abort(self, reason: str = "") -> None:
        self.reason = reason or "到达下一个每日触发点"
        self._event.set()

    @property
    def aborted(self) -> bool:
        return self._event.is_set()

    def check(self) -> None:
        if self._event.is_set():
            raise TaskAborted(self.reason)


def check_abort(abort: AbortSignal | None) -> None:
    """在阶段 / IO 边界调用；``None`` 表示非调度场景（--once、离线测试），行为不变。"""
    if abort is not None:
        abort.check()
