"""OpenAI 兼容接口客户端：会话复用、超时控制、单条失败不炸整批。"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Sequence

import aiohttp

from ..prompts import Prompt
from ..settings import ModelSettings

logger = logging.getLogger(__name__)


@dataclass
class ModelClient:
    settings: ModelSettings
    _session: aiohttp.ClientSession | None = field(default=None, init=False, repr=False)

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
        try:
            session = self._get_session()
            async with session.post(self.settings.base_url, json=payload, headers=headers) as response:
                response.raise_for_status()
                data = await response.json()
            content = data["choices"][0]["message"]["content"]
            logger.debug("[%s] 模型返回: %s", prompt.name, content)
            return content or ""
        except (asyncio.TimeoutError, aiohttp.ClientError, KeyError, IndexError, TypeError) as exc:
            logger.warning("[%s] 模型调用失败，返回空串兜底: %s", prompt.name, exc)
            return ""

    async def batch(self, prompt: Prompt, user_contents: Sequence[str]) -> list[str]:
        """并发调用；单条异常只影响该条，返回顺序与入参一致。"""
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
