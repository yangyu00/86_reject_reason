"""OpenAI 兼容接口客户端：会话复用、TPM 自适应限流、超时控制、单条失败不炸整批。"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Sequence

import aiohttp

from ..prompts import Prompt
from ..settings import ModelSettings
from .rate_limiter import TPMLimiter, estimate_tokens

logger = logging.getLogger(__name__)


@dataclass
class ModelClient:
    settings: ModelSettings
    limiter: TPMLimiter = field(init=False, repr=False)
    _session: aiohttp.ClientSession | None = field(default=None, init=False, repr=False)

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

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            # verify_ssl=True → 使用默认校验；False → 兼容内网自签/HTTP 场景
            connector = aiohttp.TCPConnector(ssl=None if self.settings.verify_ssl else False)
            timeout = aiohttp.ClientTimeout(total=self.settings.timeout_seconds)
            self._session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self._session

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def complete(self, prompt: Prompt, user_content: str) -> str:
        """按用量预约 → 调用 → 按真实 usage 结算；429 退避重试；单条失败兜底空串。"""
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
        for attempt in range(self.settings.max_429_retries + 1):
            ticket = await self.limiter.acquire(estimated)
            try:
                session = self._get_session()
                async with session.post(self.settings.base_url, json=payload, headers=headers) as response:
                    if response.status == 429:
                        retry_after = response.headers.get("Retry-After")
                        if retry_after and retry_after.strip().isdigit():
                            delay = float(retry_after)
                        else:
                            delay = self.settings.retry_429_base_seconds * (2 ** attempt)
                        logger.warning(
                            "[%s] 429 触发（第 %d/%d 次），%.1fs 后重试",
                            prompt.name,
                            attempt + 1,
                            self.settings.max_429_retries + 1,
                            delay,
                        )
                        await self.limiter.settle(ticket, 0)  # 被拒请求未真正计费
                        await self.limiter.penalize(estimated)  # 但说明估算偏乐观，加一道缓冲
                        await asyncio.sleep(min(delay, 300.0))
                        continue
                    response.raise_for_status()
                    data = await response.json()
                content = data["choices"][0]["message"]["content"]
                total = _total_tokens(data.get("usage"))
                if total is not None:
                    await self.limiter.settle(ticket, total)
                logger.debug("[%s] 模型返回: %s", prompt.name, content)
                return content or ""
            except (asyncio.TimeoutError, aiohttp.ClientError, KeyError, IndexError, TypeError) as exc:
                # 无 usage / 网络异常时保留原预约（保守），避免低估额度
                logger.warning("[%s] 模型调用失败，返回空串兜底: %s", prompt.name, exc)
                return ""
        logger.warning("[%s] 429 重试耗尽，返回空串兜底", prompt.name)
        return ""

    async def batch(self, prompt: Prompt, user_contents: Sequence[str]) -> list[str]:
        """并发调用；各请求在 TPMLimiter 内排队预约，单条异常只影响该条。"""
        if not user_contents:
            return []
        results = await asyncio.gather(
            *(self.complete(prompt, content) for content in user_contents),
            return_exceptions=True,
        )
        output: list[str] = []
        for result in results:
            if isinstance(result, BaseException):
                logger.warning("[%s] 并发调用异常，返回空串兜底: %s", prompt.name, result)
                output.append("")
            else:
                output.append(result)
        return output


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
