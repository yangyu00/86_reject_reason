"""OpenAI 兼容接口客户端：会话复用、TPM 自适应限流、全局并发闸门、统一重试。

重构要点：新增 ``max_concurrency`` 信号量，让阶段一在 10 万条量级下也不会一次性
创建海量并发请求；TPM 限流仍负责额度，信号量只负责同时在途数量。
"""

from __future__ import annotations

import asyncio
import logging
import random
from dataclasses import dataclass, field
from typing import Callable, Sequence

import aiohttp

from ..prompts import Prompt
from ..settings import ModelSettings
from .rate_limiter import TPMLimiter, estimate_tokens

logger = logging.getLogger(__name__)


class RetryableModelError(RuntimeError):
    """可重试的模型响应异常。"""


@dataclass(frozen=True)
class ModelResult:
    ok: bool
    text: str = ""
    error: str = ""


@dataclass
class ModelClient:
    settings: ModelSettings
    max_concurrency: int = 8
    limiter: TPMLimiter = field(init=False, repr=False)
    _session: aiohttp.ClientSession | None = field(default=None, init=False, repr=False)
    _slots: asyncio.Semaphore | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        self.limiter = TPMLimiter(
            tpm_limit=self.settings.tpm_limit,
            window_seconds=self.settings.tpm_window_seconds,
            safety_ratio=self.settings.tpm_safety_ratio,
        )

    async def __aenter__(self) -> "ModelClient":
        return self

    async def __aexit__(self, *exc_info) -> None:
        await self.close()

    def _semaphore(self) -> asyncio.Semaphore:
        # 延迟到事件循环内创建，避免跨 loop 绑定问题
        if self._slots is None:
            self._slots = asyncio.Semaphore(max(1, self.max_concurrency))
        return self._slots

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(ssl=None if self.settings.verify_ssl else False)
            timeout = aiohttp.ClientTimeout(total=self.settings.timeout_seconds)
            self._session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self._session

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def complete_checked(
        self,
        prompt: Prompt,
        user_content: str,
        *,
        validate: Callable[[str], bool] | None = None,
    ) -> ModelResult:
        """按用量预约 → 调用 → 结算；所有可重试失败统一退避；返回可判定结果。"""
        estimated = estimate_tokens(
            prompt.system,
            user_content,
            tokens_per_char=self.settings.tokens_per_char,
            reserve_output_tokens=self.settings.reserve_output_tokens,
        )
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.settings.api_key}",
        }
        payload = {
            "model": self.settings.name,
            "messages": [
                {"role": "system", "content": prompt.system},
                {"role": "user", "content": user_content},
            ],
            "temperature": self.settings.temperature,
        }

        async with self._semaphore():
            for attempt in range(self.settings.max_retries + 1):
                ticket = await self.limiter.acquire(estimated)
                try:
                    session = self._get_session()
                    async with session.post(
                        self.settings.base_url, json=payload, headers=headers
                    ) as response:
                        if response.status == 429:
                            if attempt >= self.settings.max_429_retries:
                                await self.limiter.settle(ticket, 0)
                                logger.warning("[%s] 429 重试耗尽，判定为失败", prompt.name)
                                return ModelResult(False, "", "429 重试耗尽")
                            retry_after = response.headers.get("Retry-After")
                            if retry_after and retry_after.strip().isdigit():
                                delay = float(retry_after)
                            else:
                                delay = self.settings.retry_429_base_seconds * (2 ** attempt)
                            logger.warning(
                                "[%s] 429 触发（第 %d/%d 次），%.1fs 后重试",
                                prompt.name, attempt + 1, self.settings.max_429_retries + 1, delay,
                            )
                            await self.limiter.settle(ticket, 0)
                            await self.limiter.penalize(estimated)
                            await asyncio.sleep(min(delay, 300.0))
                            continue
                        if response.status >= 500:
                            raise RetryableModelError(f"服务端返回 {response.status}")
                        response.raise_for_status()
                        data = await response.json()
                    content = data["choices"][0]["message"]["content"] or ""
                    if not content.strip():
                        raise RetryableModelError("模型返回空内容")
                    if validate is not None and not validate(content):
                        raise RetryableModelError("模型返回内容不符合格式约定")
                    total = _total_tokens(data.get("usage"))
                    if total is not None:
                        await self.limiter.settle(ticket, total)
                    logger.debug("[%s] 模型返回: %s", prompt.name, content)
                    return ModelResult(True, content)
                except (
                    asyncio.TimeoutError,
                    aiohttp.ClientError,
                    KeyError,
                    IndexError,
                    TypeError,
                    RetryableModelError,
                ) as exc:
                    if attempt >= self.settings.max_retries:
                        logger.warning("[%s] 模型调用重试耗尽，判定为失败: %s", prompt.name, exc)
                        return ModelResult(False, "", str(exc))
                    delay = min(
                        self.settings.retry_base_seconds * (2 ** attempt),
                        self.settings.retry_max_seconds,
                    )
                    delay += random.uniform(0, self.settings.retry_jitter_seconds)
                    logger.warning(
                        "[%s] 模型调用失败（第 %d/%d 次），%.2fs 后重试: %s",
                        prompt.name, attempt + 1, self.settings.max_retries + 1, delay, exc,
                    )
                    await asyncio.sleep(delay)

        return ModelResult(False, "", "重试耗尽")

    async def complete(self, prompt: Prompt, user_content: str) -> str:
        """失败返回空串兜底，单条失败不炸整批。"""
        result = await self.complete_checked(prompt, user_content)
        return result.text if result.ok else ""

    async def batch_checked(
        self,
        prompt: Prompt,
        user_contents: Sequence[str],
        *,
        validate: Callable[[str], bool] | None = None,
    ) -> list[ModelResult]:
        """并发调用；逐条返回成功/失败，供 checkpoint 精确落盘。"""
        if not user_contents:
            return []
        results = await asyncio.gather(
            *(self.complete_checked(prompt, content, validate=validate) for content in user_contents),
            return_exceptions=True,
        )
        output: list[ModelResult] = []
        for result in results:
            if isinstance(result, BaseException):
                logger.warning("[%s] 并发调用异常，判定为失败: %s", prompt.name, result)
                output.append(ModelResult(False, "", str(result)))
            else:
                output.append(result)
        return output

    async def batch(self, prompt: Prompt, user_contents: Sequence[str]) -> list[str]:
        """各请求在 TPMLimiter 内排队预约，单条异常只影响该条。"""
        results = await self.batch_checked(prompt, user_contents)
        return [result.text if result.ok else "" for result in results]


def _total_tokens(usage: object) -> int | None:
    """从 OpenAI 兼容 usage 中取总 token；缺失或非法返回 None（保留预估）。"""
    if not isinstance(usage, dict):
        return None
    total = usage.get("total_tokens")
    if not isinstance(total, (int, float)) or total <= 0:
        prompt_tokens = usage.get("prompt_tokens") or 0
        completion_tokens = usage.get("completion_tokens") or 0
        if isinstance(prompt_tokens, (int, float)) and isinstance(completion_tokens, (int, float)):
            total = prompt_tokens + completion_tokens
    if isinstance(total, (int, float)) and total > 0:
        return int(total)
    return None
