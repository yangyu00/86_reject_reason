"""NDJSON 流式输出协议（code / message / data{id,type,content,think}）。

- ``type=4, think=True``：思考态，承载占比统计；
- ``type=5, think=False``：正式回答，承载各业务优化建议；
- 每个分片都是一行完整 JSON，以 ``\\n`` 结尾，media_type 为 ``application/x-ndjson``。
"""

from __future__ import annotations

import json
from typing import AsyncIterator

NDJSON_MEDIA_TYPE = "application/x-ndjson"


def ndjson_line(content: str, *, msg_type: int, think: bool) -> str:
    envelope = {
        "code": 200,
        "message": "成功",
        "data": {"id": 1, "type": msg_type, "content": content, "think": think},
    }
    return json.dumps(envelope, ensure_ascii=False) + "\n"


async def iter_ndjson_lines(
    text: str, *, msg_type: int = 4, think: bool = True, chunk_size: int = 24
) -> AsyncIterator[str]:
    payload = text or ""
    step = max(1, chunk_size)
    for start in range(0, len(payload), step):
        yield ndjson_line(payload[start : start + step], msg_type=msg_type, think=think)


def render_stats_table(reason_stats: dict[str, float]) -> str:
    headers = ["拒绝原因", "占比(%)"]
    table = f"| {headers[0]} | {headers[1]} |\n"
    table += f"| {'-' * len(headers[0])} | {'-' * len(headers[0])} |\n"
    for key, value in reason_stats.items():
        table += f"| {key} | {value} |\n"
    return table


async def generate_msg(
    reason_stats: dict[str, float],
    suggestions_by_type: dict[str, str],
    md_form: bool = False,
) -> AsyncIterator[str]:
    """组合「占比 → 建议」两段流。"""
    if md_form:
        async for line in iter_ndjson_lines(
            render_stats_table(reason_stats), msg_type=4, think=True
        ):
            yield line
    else:
        yield ndjson_line(
            json.dumps(reason_stats, ensure_ascii=False), msg_type=4, think=True
        )

    if not suggestions_by_type:
        # 无建议数据时也给出一个正式态收尾，避免流里只有思考态
        yield ndjson_line("", msg_type=5, think=False)
        return

    for business_type, suggestion in suggestions_by_type.items():
        yield ndjson_line(f"**{business_type}**", msg_type=5, think=False)
        async for line in iter_ndjson_lines(f"{suggestion}\n\n", msg_type=5, think=False):
            yield line
