"""两个查询接口（FastAPI，仅在 --serve 时加载）。

- ``POST /api/rejectReasonEchoAll``：查某日全部业务的总体占比 + 各业务优化建议；
- ``POST /api/rejectReasonEchoOne``：查某日单个业务的占比表格 + 该业务优化建议。

请求体模型必须定义在模块顶层：置于 ``create_app`` 内部时，FastAPI 在
``from __future__ import annotations`` 下无法解析该局部类，会把 args 当作 query 参数返回 422。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from ..infra.sqlite_repository import ResultRepository
from .date_extract import get_date
from .query_service import get_origin_data, match_business_type
from .streaming import NDJSON_MEDIA_TYPE, generate_msg, nd_json_faker

if TYPE_CHECKING:
    from ..settings import Settings


class Args(BaseModel):
    user_query: str = Field(
        default="",
        description="用户问话",
        examples=["帮我查下昨天的营销复盘分析报告"],
    )


def create_app(settings: "Settings"):
    app = FastAPI(title="86_reject_reason 查询服务", version="0.5.0")
    app.state.model_client = None  # 由 web.serve_api 注入，生命周期随 uvicorn

    # 读侧启动时也保证表结构存在，并开启 WAL，避免与调度进程互相阻塞
    ResultRepository(settings.sqlite_path).ensure_schema()

    def _client():
        client = app.state.model_client
        if client is None:
            raise RuntimeError("模型客户端未初始化，请通过 python -m reject_reason --serve 启动")
        return client

    @app.get("/api/health")
    async def health():
        return {
            "code": 200,
            "db_path": str(settings.sqlite_path),
            "abtext_rows": ResultRepository(settings.sqlite_path).count_rows(),
            "business_types": sorted(settings.allowed_business_types),
        }

    @app.post("/api/rejectReasonEchoAll")
    async def reject_reason_echo_all(args: Args):
        recall_date = await get_date(args.user_query, _client())
        if not recall_date:
            return StreamingResponse(
                nd_json_faker("请指定查询日期", msg_type=5, think=False),
                media_type=NDJSON_MEDIA_TYPE,
            )
        stats_info_dict, rec_info_dict = await get_origin_data(settings, recall_date)
        if not stats_info_dict and not rec_info_dict:
            return StreamingResponse(
                nd_json_faker(f"{recall_date} 暂无汇总数据", msg_type=5, think=False),
                media_type=NDJSON_MEDIA_TYPE,
            )
        return StreamingResponse(
            generate_msg(stats_info_dict, rec_info_dict),
            media_type=NDJSON_MEDIA_TYPE,
        )

    @app.post("/api/rejectReasonEchoOne")
    async def reject_reason_echo_one(args: Args):
        recall_date = await get_date(args.user_query, _client())
        retrieval_type = match_business_type(
            args.user_query, settings.allowed_business_types
        )
        if not recall_date or retrieval_type is None:
            types_text = "，".join(sorted(settings.allowed_business_types))
            hint = f"请同时指定查询日期和业务类型，业务类型包括：{types_text}"
            return StreamingResponse(
                nd_json_faker(hint, msg_type=5, think=False),
                media_type=NDJSON_MEDIA_TYPE,
            )
        stats_info_dict, rec_info_dict = await get_origin_data(
            settings, recall_date, retrieval_type
        )
        if not stats_info_dict and not rec_info_dict:
            return StreamingResponse(
                nd_json_faker(
                    f"{recall_date} / {retrieval_type} 暂无汇总数据",
                    msg_type=5, think=False,
                ),
                media_type=NDJSON_MEDIA_TYPE,
            )
        return StreamingResponse(
            generate_msg(stats_info_dict, rec_info_dict, md_form=True),
            media_type=NDJSON_MEDIA_TYPE,
        )

    return app
