"""读侧解析纯函数：把库里存的汇总正文还原成结构化字典。

与写侧 ``BusinessSummarizer._distribution`` / ``_DISTRIBUTION_SEPARATOR`` 严格对齐：
- 分布行为 ``{label:<60} {percent:^40}``，行尾是百分比；行尾填充空格允许被
  裁剪（样例 ``WA023520261122042929.txt`` 即有一行宽 83 而非 101），解析不依赖
  总宽度；
- 分布块与优化建议之间由 80 个 ``=`` 分隔。

解析按行尾百分比取标签，重复标签累加占比，脏行记日志后跳过。
"""

from __future__ import annotations

import logging
import re
from collections import defaultdict

logger = logging.getLogger(__name__)

SEPARATOR = "=" * 80
_PERCENT_AT_END_RE = re.compile(r"(\d+(?:\.\d+)?)\s*%\s*$")


def normalize_date(value: object) -> str:
    """把 LLM 抽取的日期统一成库内 ``daily_rejection_summary.date`` 的 8 位 ``YYYYMMDD``。

    容错覆盖 ``20261201`` / ``2026-12-01`` / ``2026/12/1`` / ``2026年12月1日`` /
    ``20261201000000`` 等常见写法；无法识别返回空串，由路由层提示用户补充日期。
    """
    if value is None:
        return ""
    raw = str(value).strip()
    if not raw:
        return ""
    parts = re.findall(r"\d+", raw)
    if len(parts) >= 3 and len(parts[0]) == 4:
        year, month, day = parts[0], parts[1].zfill(2), parts[2].zfill(2)
        if len(month) == 2 and len(day) == 2:
            return f"{year}{month}{day}"
    digits = re.sub(r"\D", "", raw)
    return digits[:8] if len(digits) >= 8 else ""


def split_body(text: str) -> tuple[str, str]:
    """拆成「占比分布块 / 优化建议块」；格式不符抛 ValueError 由调用方跳过。"""
    if not isinstance(text, str) or SEPARATOR not in text:
        raise ValueError("汇总正文缺少 80 个等号分隔符")
    stats_info, rec_info = text.split(SEPARATOR, 1)
    return stats_info, rec_info.strip()


def stats_str2dict(stats_info_str: str) -> dict[str, float]:
    stats_info_dict: dict[str, float] = {}
    for reason_str in (stats_info_str or "").splitlines():
        line = reason_str.strip()
        if not line:
            continue
        match = _PERCENT_AT_END_RE.search(line)
        if not match:
            logger.warning("跳过无法解析的占比行: %r", line)
            continue
        label = line[: match.start()].strip()
        if not label:
            logger.warning("占比行缺少标签: %r", line)
            continue
        try:
            percent = float(match.group(1))
        except ValueError:
            logger.warning("占比非法: %r", line)
            continue
        stats_info_dict[label] = stats_info_dict.get(label, 0.0) + percent
    return stats_info_dict


def percent2number(stats_info_dict: dict[str, float], number: int) -> dict[str, int]:
    """按该业务当日明细条数，把占比还原成条数，供跨业务加权汇总。

    库里只存每业务占比而非全量明细，用 ``round`` 减小取整误差；结果仍是近似值。
    """
    return {
        key: round(int(number) * value * 0.01)
        for key, value in stats_info_dict.items()
    }


def number2percent(
    stats_info_dict: dict[str, float], decimal_places: int = 2
) -> dict[str, float]:
    """条数 → 总体占比（保留 N 位小数）；全零输入返回空字典。"""
    total = sum(stats_info_dict.values())
    if total <= 0:
        return {}
    return {
        key: round((value / total) * 100, decimal_places)
        for key, value in stats_info_dict.items()
    }


def merge_stats(per_business: list[dict[str, int]]) -> dict[str, int]:
    merged: dict[str, int] = defaultdict(int)
    for one in per_business:
        for key, value in one.items():
            merged[key] += value
    return dict(merged)
