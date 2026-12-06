"""TPM 自适应限流器：滑动窗口预约 + 真实用量结算 + 429 惩罚。

每次模型调用按以下流程限流：

1. 请求前按 (system + user) 字符数 × 字符/token 比 + 输出预留估算 token；
2. 在滑动窗口内**原子预约**额度（并发请求排队预约，不会一起冲过去）；
3. 额度不足时，只在锁内算出「最早一批预约过期」的等待时长，**释放锁后再等待**；
4. 响应带 usage 时按真实 total_tokens 结算：高估退还、低估补记；结算会唤醒等待者，
   让退还出来的额度立刻可用，而不必睡满整个窗口；
5. 服务端仍返回 429 → 退避重试 + 窗口内插入惩罚事件，后续请求自动更保守。

第 3 点是吞吐关键：旧实现把 ``await sleep(wait)`` 放在 ``async with self._lock``
内，等待期间 ``settle()`` / ``acquire()`` / ``penalize()`` 全部被串行阻塞，
高估的额度无法及时退还。现在等待不持锁，结算可随时进锁。

单进程 asyncio 内所有模型调用共享一个 TPMLimiter 实例即可。
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import deque
from dataclasses import dataclass
from typing import Awaitable, Callable, Deque, Dict, Optional

logger = logging.getLogger(__name__)


def estimate_tokens(
    system: str,
    user_content: str,
    *,
    tokens_per_char: float = 1.0,
    reserve_output_tokens: int = 1024,
) -> int:
    """粗估单次请求 token 数。

    内网模型 tokenizer 不公开：按字符数比例估算输入，
    再加一段输出预留；真实用量回来后由 TPMLimiter.settle() 校正。
    """
    chars = len(system) + len(user_content)
    return math.ceil(chars * tokens_per_char) + max(0, reserve_output_tokens)


@dataclass
class _Entry:
    id: int
    at: float
    tokens: int


class TPMLimiter:
    """60 秒滑动窗口的 token 额度预约器（同一事件循环内由 Lock 串行化状态）。"""

    def __init__(
        self,
        *,
        tpm_limit: int = 100_000,
        window_seconds: float = 60.0,
        safety_ratio: float = 0.9,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if tpm_limit <= 0:
            raise ValueError("tpm_limit 必须大于 0")
        if window_seconds <= 0:
            raise ValueError("window_seconds 必须大于 0")
        if not 0 < safety_ratio <= 1:
            raise ValueError("safety_ratio 必须在 (0, 1] 之间")
        self.raw_limit = tpm_limit
        self.window = float(window_seconds)
        self.effective_limit = max(1, int(tpm_limit * safety_ratio))
        self._clock = clock
        self._sleep = sleeper
        self._lock = asyncio.Lock()
        self._wakeup = asyncio.Event()
        self._entries: Dict[int, _Entry] = {}
        self._order: Deque[int] = deque()
        self._next_id = 0
        # 离线回归可注入假时钟 / 假 sleeper；此时按注入的 sleeper 推进，
        # 不走真实时间的 Event.wait()，避免假时间不推进导致空转。
        self._injected_clock = clock is not time.monotonic or sleeper is not asyncio.sleep

    def _purge(self, now: float) -> None:
        cutoff = now - self.window
        while self._order:
            entry = self._entries[self._order[0]]
            if entry.at > cutoff:
                break
            self._order.popleft()
            del self._entries[entry.id]

    def _used(self) -> int:
        return sum(entry.tokens for entry in self._entries.values())

    def _append(self, at: float, tokens: int) -> _Entry:
        self._next_id += 1
        entry = _Entry(self._next_id, at, max(0, tokens))
        self._entries[entry.id] = entry
        self._order.append(entry.id)
        return entry

    async def _wait_outside_lock(self, wait: float) -> None:
        """锁外等待：要么被结算提前唤醒，要么等到窗口里最早的预约过期。"""
        if self._injected_clock:
            await self._sleep(wait)
            return
        try:
            await asyncio.wait_for(self._wakeup.wait(), timeout=wait)
        except asyncio.TimeoutError:
            pass

    async def acquire(self, tokens: int) -> int:
        """预约额度；不足时释放锁后按需等待，返回结算凭据（预约条目 id）。"""
        want = max(1, math.ceil(tokens))
        if want > self.effective_limit:
            logger.warning(
                "单次预估 %d tokens 超过有效额度 %d，按额度封顶（建议调小分块或输出预留）",
                want,
                self.effective_limit,
            )
            want = self.effective_limit

        while True:
            async with self._lock:
                now = self._clock()
                self._purge(now)
                used = self._used()
                if used + want <= self.effective_limit:
                    return self._append(now, want).id
                if not self._order:
                    # 已封顶仍走到这里说明配置异常，快速失败而不是死循环
                    raise RuntimeError("TPM 窗口状态异常：无过期条目却无法预约")
                oldest = self._entries[self._order[0]]
                wait = max(oldest.at + self.window - now, 0.001)
                self._wakeup.clear()
                logger.debug(
                    "TPM 窗口已满 %d/%d，锁外等待 %.2fs（可被结算提前唤醒）",
                    used,
                    self.effective_limit,
                    wait,
                )
            # 关键：睡眠发生在锁外，settle()/penalize() 不会被挡住。
            await self._wait_outside_lock(wait)

    async def settle(self, ticket_id: int, actual_tokens: Optional[int]) -> None:
        """按真实用量结算；None 表示拿不到 usage，保留保守预估。"""
        if actual_tokens is None:
            return
        actual = max(0, math.ceil(actual_tokens))
        changed = False
        async with self._lock:
            entry = self._entries.get(ticket_id)
            if entry is not None:
                changed = actual != entry.tokens
                if changed:
                    logger.debug("TPM 结算：预估 %d → 实际 %d", entry.tokens, actual)
                    entry.tokens = actual
        if changed:
            # 高估退还后立刻叫醒等待者，不必睡满窗口。
            self._wakeup.set()

    async def penalize(self, tokens: int, factor: float = 1.0) -> None:
        """429 等信号：额外占用一段额度，让后续请求自动放慢。"""
        extra = max(1, math.ceil(tokens * max(factor, 0.0)))
        async with self._lock:
            now = self._clock()
            self._purge(now)
            self._append(now, extra)
            logger.debug("TPM 惩罚：额外预约 %d tokens", extra)
