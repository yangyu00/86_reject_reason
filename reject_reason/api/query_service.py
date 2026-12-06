"""读侧查询：直接查本地 SQLite 汇总库。

- 与写侧共用 ``Settings.sqlite_path`` 和 ``ResultRepository`` 的表结构；
- sqlite3 是同步 API，用 ``asyncio.to_thread`` 让出事件循环，不阻塞流式响应；
- 日期在入口归一化；业务白名单读 ``Settings.allowed_business_types``。
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING

from ..infra.sqlite_repository import ResultRepository
from .parsing import (
    merge_stats,
    normalize_date,
    number2percent,
    percent2number,
    split_body,
    stats_str2dict,
)

if TYPE_CHECKING:
    from ..settings import Settings

logger = logging.getLogger(__name__)


async def get_summaries(
    settings: "Settings", retrieval_date: str, retrieval_type: str | None = None
) -> list[tuple[str, int, str]]:
    date_str = normalize_date(retrieval_date)
    if not date_str:
        logger.warning("无法识别查询日期: %r", retrieval_date)
        return []
    return await asyncio.to_thread(
        ResultRepository(settings.sqlite_path).query_summaries, date_str, retrieval_type
    )


def match_business_type(user_query: str, allowed: frozenset | set) -> str | None:
    """从用户问话里匹配业务类型；按长度降序，避免短词先命中造成误判。"""
    for candidate in sorted((item for item in allowed if item), key=len, reverse=True):
        if candidate in (user_query or ""):
            return candidate
    return None


async def load_summary_payload(
    settings: "Settings",
    retrieval_date: str,
    retrieval_type: str | None = None,
) -> tuple[dict[str, float], dict[str, str]]:
    """还原成 (占比字典, {业务类型: 优化建议})。

    未指定业务类型：各业务按 ``number`` 加权还原成条数后汇总，再算总体占比（近似）。
    指定业务类型：直接使用库里存的该业务百分比（精确，不经二次换算）。
    """
    all_summaries = await get_summaries(settings, retrieval_date, retrieval_type)
    reason_stats: dict[str, float] = {}
    suggestions_by_type: dict[str, str] = {}

    if retrieval_type is None and len(all_summaries) >= 1:
        all_stats_list: list[dict[str, int]] = []
        for pro_type, number, text in all_summaries:
            try:
                one_stats_text, one_suggestion = split_body(text)
                all_stats_list.append(
                    percent2number(stats_str2dict(one_stats_text), number)
                )
                suggestions_by_type[pro_type] = one_suggestion
            except Exception as exc:
                logger.exception("分解数据失败，跳过该业务: %s", exc)
        reason_stats = number2percent(merge_stats(all_stats_list))

    elif retrieval_type is not None and len(all_summaries) == 1:
        try:
            pro_type, _number, text = all_summaries[0]
            stats_text, suggestion = split_body(text)
            reason_stats = stats_str2dict(stats_text)
            suggestions_by_type[pro_type] = suggestion
        except Exception as exc:
            logger.exception("分解数据失败: %s", exc)

    return reason_stats, suggestions_by_type
