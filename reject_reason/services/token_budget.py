"""按模型上下文窗口 / TPM 窗口动态装桶，替代「固定 100 条一段」。

两类预算：
1. request_budget：单次请求的输入预算（上下文窗口 - 输出预留 - system - 模板），
   用于「多条拼成一份提示词」的阶段二分段与归纳；
2. batch_budget：一批并发请求的 TPM 窗口预算，用于阶段一分批。

固定条数之所以是 100，本质是怕撑爆上下文；这里把约束写成 token 预算，
按每条实际渲染长度贪心装桶，短文本自然多装、长文本自动少装。
内网模型 tokenizer 不公开，沿用项目原有的「字符数 × 系数」粗估 + 安全系数。
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Iterable, Iterator, TypeVar

if TYPE_CHECKING:
    from ..prompts import Prompt
    from ..settings import ModelSettings

logger = logging.getLogger(__name__)
T = TypeVar("T")


def text_tokens(text: str, tokens_per_char: float = 1.0) -> int:
    """字符数粗估 token；系数下限防止误配 0 导致分桶失效。"""
    return math.ceil(len(text) * max(tokens_per_char, 0.01))


@dataclass(frozen=True)
class TokenBudget:
    """一个「桶」允许容纳的 token 总量。"""

    context_window: int = 32768
    max_output_tokens: int = 2048
    system_tokens: int = 0
    template_tokens: int = 0
    tokens_per_char: float = 1.0
    safety_ratio: float = 0.9
    reserve_output_tokens: int = 0
    tpm_ceiling: int = 0          # >0 时再按 TPM 窗口有效额度封顶
    max_items: int = 0            # >0 时作为条数硬上限（兼容旧配置）

    @property
    def usable(self) -> int:
        raw = self.context_window - self.max_output_tokens - self.system_tokens - self.template_tokens
        budget = int(max(0, raw) * min(max(self.safety_ratio, 0.01), 1.0))
        if self.tpm_ceiling > 0:
            budget = min(budget, self.tpm_ceiling)
        budget -= self.reserve_output_tokens
        # 下限保护：配置写得再小，也别退化成「一条一桶」
        return max(256, budget)

    def cost(self, text: str) -> int:
        return text_tokens(text, self.tokens_per_char)


def request_budget(model: "ModelSettings", prompt: "Prompt") -> TokenBudget:
    """单次请求可用输入预算（含 TPM 窗口封顶）。"""
    return TokenBudget(
        context_window=model.context_window,
        max_output_tokens=model.max_output_tokens,
        system_tokens=text_tokens(prompt.system, model.tokens_per_char),
        template_tokens=text_tokens(prompt.user_template.template, model.tokens_per_char),
        tokens_per_char=model.tokens_per_char,
        safety_ratio=model.budget_safety_ratio,
        reserve_output_tokens=model.reserve_output_tokens,
        tpm_ceiling=int(model.tpm_limit * model.tpm_safety_ratio),
    )


def batch_budget(model: "ModelSettings") -> TokenBudget:
    """一批并发请求的 token 预算：以 TPM 窗口有效额度为「窗口」。"""
    return TokenBudget(
        context_window=max(1024, int(model.tpm_limit * model.tpm_safety_ratio)),
        max_output_tokens=0,
        system_tokens=0,
        template_tokens=0,
        tokens_per_char=model.tokens_per_char,
        safety_ratio=model.budget_safety_ratio,
        reserve_output_tokens=0,
    )


def pack_by_budget(
    items: Iterable[T],
    *,
    render: Callable[[T], str],
    budget: TokenBudget,
    truncate: Callable[[T, int], T] | None = None,
) -> Iterator[list[T]]:
    """贪心装桶，顺序不变、惰性消费（不会把整个输入序列读进内存）。

    单条超预算时：先按字符比例截断并告警；仍超预算则单独成桶，
    避免「一条撑爆整批」把后续请求全部拖垮。
    """
    limit = budget.usable
    current: list[T] = []
    used = 0
    for item in items:
        text = render(item)
        cost = budget.cost(text)
        if cost > limit:
            if truncate is not None:
                max_chars = max(64, int(limit / max(budget.tokens_per_char, 0.01)))
                item = truncate(item, max_chars)
                text = render(item)
                cost = budget.cost(text)
                logger.warning(
                    "单条提示词超出预算，已截断到 %d 字符（当前 %d tokens / 上限 %d）",
                    max_chars, cost, limit,
                )
            if cost > limit:
                logger.warning("单条提示词 %d tokens 超过预算 %d，单独成桶", cost, limit)
                if current:
                    yield current
                    current, used = [], 0
                yield [item]
                continue
        if budget.max_items > 0 and len(current) >= budget.max_items:
            yield current
            current, used = [], 0
        if current and used + cost > limit:
            yield current
            current, used = [], 0
        current.append(item)
        used += cost
    if current:
        yield current
