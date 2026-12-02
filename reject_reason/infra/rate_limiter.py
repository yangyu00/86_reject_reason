"""TPM 自适应限流器：滑动窗口预约 + 真实用量结算 + 429 惩罚。

为什么不再「每块前 sleep 30 秒」：
固定等待与实际 token 消耗完全脱钩——短块白等 30 秒，长块仍可能瞬时打满
10 万 tokens/分钟额度触发 429。这里把限流下沉到每一次模型调用：

1. 请求前按 (system + user) 字符数 × 字符/token 比 + 输出预留估算 token；
2. 在 60 秒滑动窗口内**原子预约**额度（并发请求排队预约，不会一起冲过去）；
3. 额度不足时只等到「最早一批预约过期」，不固定等待；
4. 响应带 usage 时按真实 total_tokens 结算：高估退还、低估补记；
5. 服务端仍返回 429 → 退避重试 + 窗口内插入惩罚事件，后续请求自动更保守。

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

    内网模型 tokenizer 不公开，不引入 tiktoken：按字符数比例估算输入，
    再加一段输出预留；真实用量回来后由 TPMLimiter.settle() 校正。
    """
    chars = len(system) + len(user_content)
    return math.ceil(chars * tokens_per_char) + max(0, reserve_output_tokens)


@dataclass(frozen=True)
class Ticket:
    """一次预约的凭据，完成后用它按真实用量结算。"""

    id: int
    reserved: int


@dataclass
class _Entry:
    id: int
    at: float
    tokens: int


class TPMLimiter:
    """60 秒滑动窗口的 token 额度预约器（同一事件循环内由 Lock 串行化）。"""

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
        self._entries: Dict[int, _Entry] = {}
        self._order: Deque[int] = deque()
        self._next_id = 0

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

    async def acquire(self, tokens: int) -> Ticket:
        """预约额度；不足时按需等待，返回结算凭据。"""
        want = max(1, math.ceil(tokens))
        if want > self.effective_limit:
            logger.warning(
                "单次预估 %d tokens 超过有效额度 %d，按额度封顶（建议调小分块或输出预留）",
                want,
                self.effective_limit,
            )
            want = self.effective_limit
        async with self._lock:
            while True:
                now = self._clock()
                self._purge(now)
                used = self._used()
                if used + want <= self.effective_limit:
                    entry = self._append(now, want)
                    return Ticket(entry.id, want)
                if not self._order:
                    # 已封顶仍走到这里说明配置异常，快速失败而不是死循环
                    raise RuntimeError("TPM 窗口状态异常：无过期条目却无法预约")
                oldest = self._entries[self._order[0]]
                wait = max(oldest.at + self.window - now, 0.001)
                logger.debug(
                    "TPM 窗口已满 %d/%d，等待 %.2fs 让最早预约过期",
                    used,
                    self.effective_limit,
                    wait,
                )
                await self._sleep(wait)

    async def settle(self, ticket: Ticket, actual_tokens: Optional[int]) -> None:
        """按真实用量结算；None 表示拿不到 usage，保留保守预估。"""
        if actual_tokens is None:
            return
        actual = max(0, math.ceil(actual_tokens))
        async with self._lock:
            entry = self._entries.get(ticket.id)
            if entry is None:
                return  # 已滑出窗口，无需结算
            if actual != entry.tokens:
                logger.debug("TPM 结算：预估 %d → 实际 %d", entry.tokens, actual)
            entry.tokens = actual

    async def penalize(self, tokens: int, factor: float = 1.0) -> None:
        """429 等信号：额外占用一段额度，让后续请求自动放慢。"""
        extra = max(1, math.ceil(tokens * max(factor, 0.0)))
        async with self._lock:
            now = self._clock()
            self._purge(now)
            self._append(now, extra)
            logger.debug("TPM 惩罚：额外预约 %d tokens", extra)

    async def stats(self) -> dict:
        """当前窗口用量（观测 / 测试用）。"""
        async with self._lock:
            now = self._clock()
            self._purge(now)
            return {
                "used": self._used(),
                "limit": self.effective_limit,
                "pending": len(self._entries),
            }
