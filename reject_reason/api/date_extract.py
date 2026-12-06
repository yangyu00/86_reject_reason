"""用户问话 → 查询日期。

问话里已经写明明确日期时，直接本地归一化返回，**零模型往返**；只有
「昨天 / 那天 / 上周」这类相对表述才交给 ``ModelClient`` 抽取。
本地匹配比 ``normalize_date`` 严格：只认 20xx 开头的日期形态并做真实日历
校验，避免把手机号、策略 id 之类的长数字误当成日期。
"""

from __future__ import annotations

import logging
import re
from datetime import date, datetime
from typing import TYPE_CHECKING

from ..prompts import DATE_EXTRACT_PROMPT
from ..utils.text import parse_model_json
from .parsing import normalize_date

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient

logger = logging.getLogger(__name__)

_SEPARATED_DATE_RE = re.compile(
    r"(?<!\d)(20\d{2})[-/.年](\d{1,2})[-/.月](\d{1,2})(?:日)?(?!\d)"
)
_COMPACT_DATE_RE = re.compile(
    r"(?<!\d)(20\d{2})(\d{2})(\d{2})(?:\d{6})?(?!\d)"
)


def extract_date_locally(text: str) -> str:
    """返回 8 位 ``YYYYMMDD``；问话中没有明确日期则返回空串。"""
    if not text:
        return ""
    for pattern in (_SEPARATED_DATE_RE, _COMPACT_DATE_RE):
        match = pattern.search(text)
        if not match:
            continue
        try:
            year, month, day = (
                int(match.group(1)), int(match.group(2)), int(match.group(3))
            )
            date(year, month, day)  # 真实日历校验：20260230 / 号段不会命中
        except (ValueError, TypeError):
            continue
        return f"{year}{month:02d}{day:02d}"
    return ""


async def get_date(user_query: str, client: "ModelClient") -> str:
    """返回 8 位 ``YYYYMMDD``；本地命中直接返回，否则走模型抽取。"""
    text = user_query or ""
    local = extract_date_locally(text)
    if local:
        logger.debug("查询日期本地命中，跳过模型调用: %s", local)
        return local

    user_content = DATE_EXTRACT_PROMPT.render(
        user_query=text, date_now=datetime.now().strftime("%Y年%m月%d日")
    )
    result = await client.complete(DATE_EXTRACT_PROMPT, user_content)
    parsed = parse_model_json(result)
    raw_date = parsed.get("date", "") if isinstance(parsed, dict) else ""
    recall_date = normalize_date(raw_date)
    if not recall_date:
        logger.warning("日期抽取失败: query=%r model=%r parsed=%r", text, result, parsed)
    return recall_date
