"""文本处理：模型输出容错解析、号码脱敏、序列分块。全部为纯函数。"""

from __future__ import annotations

import json
import logging
import re
from itertools import islice
from typing import Any, Iterable, Iterator, Sequence, TypeVar

T = TypeVar("T")

_THINK_RE = re.compile(r"<think>[\s\S]*?</think>")
_JSON_BLOCK_RE = re.compile(r"```json\s*([\s\S]*?)\s*```", re.DOTALL)
_FIRST_OBJECT_RE = re.compile(r"\{.*?\}", re.DOTALL)
_INNER_QUOTE_RE = re.compile(r':\s*"(.*)"\s*(?=,|\n)')

logger = logging.getLogger(__name__)

# 小模型常照抄提示词示例里的 <str, 分析过程> 占位符，把字符串值写成裸文本，例如：
#   {"label_idx": 1, "analytical_process": 客户说"不用了"，}
# 这不是合法 JSON，前面的容错链全都救不回来。最后一步把已知字段的裸值补齐引号，
# 再交给 json.loads；所有字段都保留，消费端（_valid_single / align_label）无需改动。
_BARE_FIELDS = (
    "label_idx", "analytical_process", "reject_reason",
    "reason", "analysis", "process", "label", "idx", "拒绝原因", "分析过程",
)
_BARE_VALUE_RE = re.compile(
    # 负向前瞻里同时排除空白：否则冒号后的 \s* 会回溯到零长度，
    # 让检查落在空格上（放行），把 "label_idx": 1 的合法数字也误包成字符串。
    r'("(?:%s)"\s*:\s*)(?![\s"\[{\d\-])(.+?)(?=\s*[,}])'
    % "|".join(re.escape(name) for name in _BARE_FIELDS),
    re.DOTALL,
)
_BARE_TRAILING = "，, \n\r\t"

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


def _repair_bare_values(payload: str) -> str:
    """把已知字段的裸字符串值补成合法 JSON 字符串；本来合法的值一律不动。

    只处理「冒号后不是引号 / 中括号 / 花括号 / 数字 / 负号」的值，避免把
    ``"label_idx": 1`` 之类的合法标量误包成字符串。值内部未转义的英文双引号
    直接去掉（它们本就是模型多写的），尾部多写的中文/英文逗号一并清掉。
    """
    def repl(match: re.Match) -> str:
        raw = match.group(2).strip().rstrip(_BARE_TRAILING).strip()
        if not raw:
            return match.group(0)
        cleaned = raw.replace('"', "").replace("\\n", " ").strip()
        return match.group(1) + json.dumps(cleaned, ensure_ascii=False)

    return _BARE_VALUE_RE.sub(repl, payload)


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

    依次尝试：原文 → 中文标点归一化 → 清理字符串值内的多余引号 → 补齐裸字符串值。
    """
    if not text:
        return {}
    cleaned = strip_think(str(text))
    for candidate in _payload_candidates(cleaned):
        for payload in (
            candidate,
            _normalize_quotes(candidate),
            _strip_inner_quotes(_normalize_quotes(candidate)),
            _repair_bare_values(_normalize_quotes(candidate)),
        ):
            parsed = _try_loads(payload)
            if isinstance(parsed, dict):
                if payload != candidate:
                    logger.debug("模型输出经容错修复后解析成功: %s", payload[:200])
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
    """把已知长度的序列切成固定大小的块（按切片）。"""
    if size <= 0:
        raise ValueError("size 必须大于 0")
    for start in range(0, len(items), size):
        yield items[start : start + size]


def batched(items: Iterable[T], size: int) -> Iterator[list[T]]:
    """把任意可迭代对象（含生成器 / 文件流）惰性切成固定大小的批次。

    与 chunked 的区别：chunked 需要 len() 和切片，会把序列整体留在内存；
    batched 用 islice 逐批取，任意时刻只持有当前批次，适合流式读取大文件。
    """
    if size <= 0:
        raise ValueError("size 必须大于 0")
    iterator = iter(items)
    while True:
        batch = list(islice(iterator, size))
        if not batch:
            return
        yield batch
