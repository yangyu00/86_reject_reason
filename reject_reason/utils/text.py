"""文本处理：模型输出容错解析、号码脱敏、序列分块。全部为纯函数。"""

from __future__ import annotations

import json
import re
from typing import Any, Iterator, Sequence, TypeVar

T = TypeVar("T")

_THINK_RE = re.compile(r"<think>[\s\S]*?</think>")
_JSON_BLOCK_RE = re.compile(r"```json\s*([\s\S]*?)\s*```", re.DOTALL)
_FIRST_OBJECT_RE = re.compile(r"\{.*?\}", re.DOTALL)
_INNER_QUOTE_RE = re.compile(r':\s*"(.*)"\s*(?=,|\n)')

# 数字（含中文数字与常见口播变体）
_NUMBER_CHARS = "零〇Oo一壹幺二贰两三叁四肆五伍六陆七柒八捌九玖0-9"
_PHONE_RE = re.compile(r"(.){6}([%s]+[^%s]{0,5}){3,11}" % (_NUMBER_CHARS, _NUMBER_CHARS))
_MASK_RE = re.compile(r"[%s](?![个十百千gG块元下])" % _NUMBER_CHARS)


def strip_think(text: str) -> str:
    """移除推理模型输出的 <think>…</think> 片段。"""
    return _THINK_RE.sub("", text)


def _normalize_quotes(payload: str) -> str:
    return payload.replace("“", '"').replace("”", '"').replace("：", ":")


def _strip_inner_quotes(payload: str) -> str:
    """清理字符串值内多余的引号，同时保留 `键: "值"` 结构。"""
    return _INNER_QUOTE_RE.sub(
        lambda m: ': "' + m.group(1).replace('"', "") + '"', payload
    )


def _try_loads(payload: str) -> Any | None:
    try:
        return json.loads(payload)
    except (json.JSONDecodeError, TypeError):
        return None


def _payload_candidates(text: str) -> Iterator[str]:
    """按优先级给出候选 JSON 文本：代码块 → 首个花括号片段 → 首尾花括号整段 → 全文。"""
    block = _JSON_BLOCK_RE.search(text)
    if block:
        yield block.group(1)
    first = _FIRST_OBJECT_RE.search(text)
    if first:
        yield first.group()
    # 兼容嵌套对象：从第一个 { 到最后一个 }
    start, end = text.find("{"), text.rfind("}")
    if 0 <= start < end:
        yield text[start : end + 1]
    yield text


def parse_model_json(text: str | None) -> dict[str, Any]:
    """把模型返回容错解析为 dict；彻底失败返回 {}，由调用方取默认值。

    依次尝试：原文 → 中文标点归一化 → 再清理字符串值内的多余引号。
    """
    if not text:
        return {}
    cleaned = strip_think(str(text))
    for candidate in _payload_candidates(cleaned):
        for payload in (
            candidate,
            _normalize_quotes(candidate),
            _strip_inner_quotes(_normalize_quotes(candidate)),
        ):
            parsed = _try_loads(payload)
            if isinstance(parsed, dict):
                return parsed
    return {}


def mask_phone_numbers(text: str | None) -> str:
    """按启发式规则把对话文本中的号码数字打码，非字符串输入返回空串。"""
    if not isinstance(text, str):
        return ""

    def replacer(match: re.Match) -> str:
        segment = match.group()
        masked = _MASK_RE.sub("*", segment)
        if masked.count("***") < 1:
            return segment
        if masked.count("***") == 1 and "号" not in segment:
            return segment
        return masked

    return _PHONE_RE.sub(replacer, text)


def chunked(items: Sequence[T], size: int) -> Iterator[Sequence[T]]:
    """把序列切成固定大小的块。"""
    if size <= 0:
        raise ValueError("size 必须大于 0")
    for start in range(0, len(items), size):
        yield items[start : start + size]
