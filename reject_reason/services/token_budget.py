"""按模型上下文窗口 / TPM 窗口动态装桶。

两类预算：
1. request_budget：单次请求的输入预算（有效窗口 - 输出预留 - system - 模板），
   用于「多条拼成一份提示词」的阶段二分段与归纳；
2. batch_budget：一批并发请求的 TPM 窗口预算，用于阶段一分批。

有效窗口 = min(模型标称 context_window, 服务端 max_input_tokens)。
模型常常「标称 32K 上下文、但单次输入只收 16K」，只按 context_window
装桶会发出超限请求；这里把输入硬上限作为一等约束纳入动态计算，并让
下限保护不得反超该硬顶。

按每条实际渲染长度贪心装桶，短文本自然多装、长文本自动少装。
内网模型 tokenizer 不公开，按「字符数 × 系数」粗估 + 安全系数。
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
    max_input_tokens: int = 0     # >0 时与 context_window 取 min，作为服务端输入硬上限
    max_output_tokens: int = 2048
    system_tokens: int = 0
    template_tokens: int = 0
    tokens_per_char: float = 1.0
    safety_ratio: float = 0.9
    reserve_output_tokens: int = 0
    tpm_ceiling: int = 0          # >0 时再按 TPM 窗口有效额度封顶
    max_items: int = 0            # >0 时作为条数硬上限

    @property
    def effective_window(self) -> int:
        """本次请求可用于「输入 prompt」的硬上限。"""
        window = self.context_window
        if self.max_input_tokens > 0:
            window = min(window, self.max_input_tokens)
        return max(1, window)

    @property
    def hard_content_cap(self) -> int:
        """扣掉 system 与模板后，内容最多能占的 token（绝对不可突破）。"""
        return max(0, self.effective_window - self.system_tokens - self.template_tokens)

    @property
    def usable(self) -> int:
        raw = (
            self.effective_window
            - self.max_output_tokens
            - self.system_tokens
            - self.template_tokens
        )
        budget = int(max(0, raw) * min(max(self.safety_ratio, 0.01), 1.0))
        if self.tpm_ceiling > 0:
            budget = min(budget, self.tpm_ceiling)
        budget -= self.reserve_output_tokens
        # 下限保护：配置写得再小，也别退化成「一条一桶」；
        # 但下限不能反超输入硬顶，否则 16384 的约束会被 256 的兜底架空。
        budget = max(256, budget)
        cap = self.hard_content_cap
        if cap > 0:
            budget = min(budget, cap)
        return max(1, budget)

    def cost(self, text: str) -> int:
        return text_tokens(text, self.tokens_per_char)

    def max_content_chars(self) -> int:
        """按粗估系数把 token 预算换算成可写入的字符数。"""
        return max(0, int(self.usable / max(self.tokens_per_char, 0.01)))

    def clip(self, text: str) -> str:
        """把待填入模板的变量内容裁到本桶预算内，保留模板首尾结构。"""
        limit = self.max_content_chars()
        return text if limit <= 0 or len(text) <= limit else text[:limit]


def request_budget(model: "ModelSettings", prompt: "Prompt") -> TokenBudget:
    """单次请求可用输入预算（含 TPM 窗口封顶）。"""
    return TokenBudget(
        context_window=model.context_window,
        max_input_tokens=model.max_input_tokens,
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
    clip_item: Callable[[T, int], T] | None = None,
) -> Iterator[list[T]]:
    """贪心装桶，顺序不变、惰性消费（不会把整个输入序列读进内存）。

    单条超预算时单独成桶，避免「一条撑爆整批」把后续请求全部拖垮。
    ``clip_item(item, 最大字符数)`` 非空时，先把该条裁到输入硬顶内再入桶，
    保证极端长文本也不会发出超过 ``max_input_tokens`` 的请求。
    """
    limit = budget.usable
    char_limit = budget.max_content_chars()
    current: list[T] = []
    used = 0
    for item in items:
        cost = budget.cost(render(item))
        if cost > limit:
            logger.warning("单条提示词 %d tokens 超过预算 %d，单独成桶", cost, limit)
            if clip_item is not None:
                # render 可能附带换行 / 分隔符，裁一次未必刚好落进预算，
                # 按超出量继续收敛，保证单独成桶的这条也不超 16384 口径。
                chars = char_limit
                item = clip_item(item, chars)
                cost = budget.cost(render(item))
                while cost > limit and chars > 0:
                    chars = max(0, chars - (cost - limit) - 1)
                    item = clip_item(item, chars)
                    cost = budget.cost(render(item))
                logger.warning("已按输入上限裁剪该条，裁剪后估算 %d tokens", cost)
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
