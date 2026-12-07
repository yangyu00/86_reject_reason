"""OpenAI 兼容接口客户端：会话复用、TPM 自适应限流、全局并发闸门、统一重试。

``max_concurrency`` 信号量让阶段一在 10 万条量级下不会一次性创建海量并发请求；
TPM 限流负责额度，信号量只负责同时在途数量。

排障说明：所有失败路径都会带上「模型原始返回体片段」，且号码脱敏、压成单行，
便于直接定位协议不符 / 鉴权被拒 / 输出格式不符，而不必再抓包或改业务代码。

结构：``complete_checked`` 只负责重试骨架，单次 HTTP + 响应结构校验放在
``_post_once`` / ``_response_content``，退避时长由 ``_backoff_delay`` 计算。
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import random
from dataclasses import dataclass, field
from typing import Callable, Sequence

import aiohttp

from ..prompts import Prompt
from ..settings import ModelSettings
from ..utils.text import mask_phone_numbers, try_parse_model_json
from .rate_limiter import TPMLimiter, estimate_tokens

logger = logging.getLogger(__name__)

# 失败日志里最多保留的原文字符数：够看清返回格式，又不把整段对话刷进日志文件。
MAX_LOG_CHARS = 1200


def _excerpt(text: object) -> str:
    """日志用原文片段：截断 → 号码脱敏 → repr 压成单行，避免多行刷屏与日志注入。"""
    snippet = str(text)[:MAX_LOG_CHARS]
    return repr(mask_phone_numbers(snippet))


class RetryableModelError(RuntimeError):
    """可重试的模型响应异常。"""


@dataclass(frozen=True)
class ModelResult:
    ok: bool
    text: str = ""
    error: str = ""


@dataclass(frozen=True)
class _PostOutcome:
    """单次 HTTP 尝试的结果，交给重试骨架决定下一步。"""

    kind: str                       # "ok" | "429"
    text: str = ""
    body: str = ""
    retry_after: float | None = None
    total_tokens: int | None = None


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

    def _check_input_limit(self, prompt: Prompt, user_content: str) -> None:
        """最后一道防线：动态装桶应已保证不超，这里只做运行时粗估告警。

        刻意不在超限时裁 user_content 尾部——阶段一模板尾部是 JSON 输出格式
        说明，裁掉会让模型返回不可解析的内容。
        """
        limit = self.settings.max_input_tokens
        if limit <= 0:
            return
        estimated = math.ceil(
            (len(prompt.system) + len(user_content))
            * max(self.settings.tokens_per_char, 0.01)
        )
        if estimated > limit:
            logger.error(
                "[%s] 输入粗估 %d tokens 超过模型上限 %d tokens；"
                "动态装桶本应已裁剪，请核对 RR_MODEL_MAX_INPUT_TOKENS 与模板长度",
                prompt.name, estimated, limit,
            )

    def _backoff_delay(self, attempt: int) -> float:
        """指数退避 + 抖动，封顶由配置给出。"""
        base = min(
            self.settings.retry_base_seconds * (2 ** attempt),
            self.settings.retry_max_seconds,
        )
        return base + random.uniform(0, self.settings.retry_jitter_seconds)

    @staticmethod
    def _response_content(
        data: object,
        prompt_name: str,
        body: str,
        validate: Callable[[str], bool] | None,
    ) -> str:
        """校验 OpenAI 兼容响应结构并取出 content；不符约定抛可重试异常。"""
        if not isinstance(data, dict):
            logger.warning(
                "[%s] 响应 JSON 顶层不是对象: type=%s body=%s",
                prompt_name, type(data).__name__, body,
            )
            raise RetryableModelError("响应 JSON 顶层不是对象")
        choices = data.get("choices")
        if not isinstance(choices, list) or not choices:
            logger.warning(
                "[%s] 响应缺少有效 choices: keys=%s body=%s",
                prompt_name, sorted(data.keys()), body,
            )
            raise RetryableModelError("响应缺少有效 choices")
        try:
            content = choices[0]["message"]["content"] or ""
        except (KeyError, IndexError, TypeError) as exc:
            logger.warning(
                "[%s] choices 结构异常: %s body=%s", prompt_name, exc, body,
            )
            raise RetryableModelError(f"choices 结构异常: {exc}") from exc
        if not content.strip():
            logger.warning("[%s] 模型返回空内容: raw=%s", prompt_name, _excerpt(content))
            raise RetryableModelError("模型返回空内容")
        if validate is not None and not validate(content):
            parsed, parse_err = try_parse_model_json(content)
            logger.warning(
                "[%s] 模型返回内容不符合格式约定: parsed_keys=%s parsed=%s "
                "parse_err=%s raw=%s",
                prompt_name,
                sorted(parsed.keys()) if parsed else [],
                _excerpt(parsed), parse_err, _excerpt(content),
            )
            raise RetryableModelError("模型返回内容不符合格式约定")
        return content

    async def _post_once(
        self,
        prompt: Prompt,
        payload: dict,
        headers: dict,
        validate: Callable[[str], bool] | None,
        attempt: int,
        body_sink: list[str],
    ) -> _PostOutcome:
        """发一次请求：HTTP 状态分流 + 响应解析，不负责重试。"""
        session = self._get_session()
        async with session.post(
            self.settings.base_url, json=payload, headers=headers
        ) as response:
            raw = await response.text()
            body = _excerpt(raw)
            body_sink[0] = body

            if response.status == 429:
                logger.warning("[%s] 429 触发，响应体=%s", prompt.name, body)
                retry_after = response.headers.get("Retry-After")
                if retry_after and retry_after.strip().isdigit():
                    delay = float(retry_after)
                else:
                    delay = self.settings.retry_429_base_seconds * (2 ** attempt)
                return _PostOutcome("429", body=body, retry_after=delay)
            if response.status >= 500:
                logger.warning(
                    "[%s] 模型服务端错误 status=%s model=%s body=%s",
                    prompt.name, response.status, self.settings.name, body,
                )
                raise RetryableModelError(f"服务端返回 {response.status}")
            if response.status >= 400:
                # 4xx 常是鉴权 / 模型名 / 路径错误，异常文本不含 body，这里补上。
                logger.warning(
                    "[%s] 模型接口拒绝请求 status=%s model=%s body=%s",
                    prompt.name, response.status, self.settings.name, body,
                )
            response.raise_for_status()
            try:
                data = json.loads(raw)
            except (json.JSONDecodeError, TypeError, ValueError) as exc:
                logger.warning(
                    "[%s] 响应体不是合法 JSON: %s body=%s",
                    prompt.name, exc, body,
                )
                raise RetryableModelError(
                    f"响应体不是合法 JSON: {exc}"
                ) from exc

        content = self._response_content(data, prompt.name, body, validate)
        return _PostOutcome(
            "ok",
            text=content,
            body=body,
            total_tokens=_total_tokens(data.get("usage")),
        )

    async def complete_checked(
        self,
        prompt: Prompt,
        user_content: str,
        *,
        validate: Callable[[str], bool] | None = None,
    ) -> ModelResult:
        """按用量预约 → 调用 → 结算；所有可重试失败统一退避；返回可判定结果。"""
        self._check_input_limit(prompt, user_content)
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
            # 最近一次响应体片段：重试耗尽时一并打印，避免「只看到异常名」。
            body_sink = [""]
            for attempt in range(self.settings.max_retries + 1):
                ticket = await self.limiter.acquire(estimated)
                try:
                    outcome = await self._post_once(
                        prompt, payload, headers, validate, attempt, body_sink
                    )
                    last_body = body_sink[0] or "<未收到响应体>"
                    if outcome.kind == "ok":
                        if outcome.total_tokens is not None:
                            await self.limiter.settle(ticket, outcome.total_tokens)
                        logger.debug("[%s] 模型返回: %s", prompt.name, outcome.text)
                        return ModelResult(True, outcome.text)

                    # 429：单独退避，不占用通用重试的退避节奏
                    if attempt >= self.settings.max_429_retries:
                        await self.limiter.settle(ticket, 0)
                        logger.warning(
                            "[%s] 429 重试耗尽，判定为失败；响应体=%s",
                            prompt.name, last_body,
                        )
                        return ModelResult(False, "", "429 重试耗尽")
                    delay = min(outcome.retry_after or 0.0, 300.0)
                    logger.warning(
                        "[%s] 429 触发（第 %d/%d 次），%.1fs 后重试",
                        prompt.name, attempt + 1, self.settings.max_429_retries + 1, delay,
                    )
                    await self.limiter.settle(ticket, 0)
                    await self.limiter.penalize(estimated)
                    await asyncio.sleep(delay)
                    continue
                except (
                    asyncio.TimeoutError,
                    aiohttp.ClientError,
                    KeyError,
                    IndexError,
                    TypeError,
                    RetryableModelError,
                ) as exc:
                    last_body = body_sink[0] or "<未收到响应体>"
                    if attempt >= self.settings.max_retries:
                        logger.warning(
                            "[%s] 模型调用重试耗尽，判定为失败: %s；最后一次响应体=%s",
                            prompt.name, exc, last_body,
                        )
                        return ModelResult(False, "", str(exc))
                    delay = self._backoff_delay(attempt)
                    logger.warning(
                        "[%s] 模型调用失败（第 %d/%d 次），%.2fs 后重试: %s；响应体=%s",
                        prompt.name, attempt + 1, self.settings.max_retries + 1, delay, exc,
                        last_body,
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
