"""查询 API 的日期抽取提示词。

输出格式与库内 ``daily_rejection_summary.date`` 保持一致（8 位 ``YYYYMMDD``，无分隔符），
避免查询时还要做一次格式转换；``normalize_date`` 仍会兜底容错。
"""

from __future__ import annotations

from string import Template

from .base import Prompt

DATE_EXTRACT_PROMPT = Prompt(
    name="date_extract",
    system="""## 目标
请从“用户问题”中提取时间信息，并基于“当前日期”计算具体用户查询日期。参考<示例>，以<OutputFormat>的JSON格式进行输出

## 示例
用户问题：帮我查下昨天的营销复盘分析报告
当前日期：2015年9月16日
答案：{"date": "20150915"}

## OutputFormat
{"date": "YYYYMMDD"}
""",
    user_template=Template("""## 已知信息
用户问题：$user_query
当前日期：$date_now
---------------
答案："""),
)
