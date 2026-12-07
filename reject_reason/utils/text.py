"""文本处理：模型输出容错解析、号码脱敏、序列分块。全部为纯函数。"""

from __future__ import annotations

import json
import re
from itertools import islice
from typing import Any, Iterable, Iterator, Sequence, TypeVar

T = TypeVar("T")

_THINK_RE = re.compile(r"<think>[\s\S]*?</think>")
_JSON_BLOCK_RE = re.compile(r"```json\s*([\s\S]*?)\s*```", re.DOTALL)
_FIRST_OBJECT_RE = re.compile(r"\{.*?\}", re.DOTALL)
_INNER_QUOTE_RE = re.compile(r':\s*"(.*)"\s*(?=,|\n)')
# 顶层键（ASCII 标识符）：用于兜底重建「值没加引号 / 值内含未转义引号」的畸形对象。
_KV_KEY_RE = re.compile(r'("(?:[A-Za-z_][A-Za-z0-9_]*)")\s*:\s*')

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


def _try_loads_ex(payload: str) -> tuple[Any | None, str | None]:
    """json.loads 的带诊断版本：返回值 + 错误文本。"""
    try:
        return json.loads(payload), None
    except (json.JSONDecodeError, TypeError, ValueError) as exc:
        return None, f"{type(exc).__name__}: {exc}"


def _try_loads(payload: str) -> Any | None:
    return _try_loads_ex(payload)[0]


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


def _repair_bare_values(payload: str) -> dict[str, Any] | None:
    """兜底修复：字符串值缺外层引号 / 值内含未转义双引号 / 值跨行。

    仅在常规解析全部失败后调用。按顶层键切分值段：合法标量或结构原样保留；
    其余整段按字符串重新用 json.dumps 包裹，由 dumps 负责转义内部引号与换行，
    因此 ``客户说"不需要"`` 与跨行文本都能还原成合法 JSON 字符串。
    嵌套对象不进入此分支，避免按顶层键切错层级。
    """
    start, end = payload.find("{"), payload.rfind("}")
    if start < 0 or end <= start:
        return None
    inner = payload[start + 1 : end]
    if "{" in inner:
        return None
    keys = list(_KV_KEY_RE.finditer(inner))
    if not keys:
        return None
    rebuilt: list[str] = []
    for i, match in enumerate(keys):
        value_end = keys[i + 1].start() if i + 1 < len(keys) else len(inner)
        raw = inner[match.end() : value_end].strip().rstrip(",，").rstrip()
        if not raw:
            value_json = '""'
        else:
            parsed_value, err = _try_loads_ex(raw)
            if err is None:
                value_json = json.dumps(parsed_value, ensure_ascii=False)
            else:
                text = raw
                # 已有一对包裹引号但内部引号未转义时，剥掉外层再交给 dumps
                if len(text) >= 2 and text.startswith('"') and text.endswith('"'):
                    text = text[1:-1]
                value_json = json.dumps(text, ensure_ascii=False)
        rebuilt.append(f"{match.group(1)}: {value_json}")
    obj, err = _try_loads_ex("{" + ", ".join(rebuilt) + "}")
    return obj if err is None and isinstance(obj, dict) else None


def try_parse_model_json(text: str | None) -> tuple[dict[str, Any], str | None]:
    """容错解析模型输出，返回 (dict, 最后一次解析错误)。

    依次尝试：原文 → 中文标点归一化 → 清理值内多余引号 → 重建缺引号的值。
    彻底失败返回 ({}, 错误文本)，错误文本供日志直接定位格式问题。
    """
    if not text:
        return {}, "空内容"
    cleaned = strip_think(str(text))
    last_error: str | None = None
    for candidate in _payload_candidates(cleaned):
        normalized = _normalize_quotes(candidate)
        for payload in (candidate, normalized, _strip_inner_quotes(normalized)):
            parsed, err = _try_loads_ex(payload)
            if err is None and isinstance(parsed, dict):
                return parsed, None
            if err:
                last_error = err
        repaired = _repair_bare_values(normalized)
        if repaired is not None:
            return repaired, None
    return {}, last_error or "未找到可解析的 JSON 对象"


def parse_model_json(text: str | None) -> dict[str, Any]:
    """把模型返回容错解析为 dict；彻底失败返回 {}，由调用方取默认值。

    与 try_parse_model_json 共用同一套容错链路，保证校验侧与业务侧解析结果一致。
    """
    return try_parse_model_json(text)[0]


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
