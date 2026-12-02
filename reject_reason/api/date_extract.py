"""用户问话 → 查询日期，复用 ``ModelClient`` / ``Prompt`` / JSON 容错解析。"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING

from ..prompts import DATE_EXTRACT_PROMPT
from ..utils.text import parse_model_json
from .parsing import normalize_date

if TYPE_CHECKING:
    from ..infra.model_client import ModelClient

logger = logging.getLogger(__name__)


async def get_date(user_query: str, client: "ModelClient") -> str:
    """返回 8 位 ``YYYYMMDD``；解析失败 / 模型失败返回空串。"""
    user_content = DATE_EXTRACT_PROMPT.render(
        user_query=user_query or "", date_now=datetime.now().strftime("%Y年%m月%d日")
    )
    text = await client.complete(DATE_EXTRACT_PROMPT, user_content)
    parsed = parse_model_json(text)
    raw_date = parsed.get("date", "") if isinstance(parsed, dict) else ""
    recall_date = normalize_date(raw_date)
    if not recall_date:
        logger.warning("日期抽取失败: query=%r model=%r parsed=%r", user_query, text, parsed)
    return recall_date
