"""两个查询接口（FastAPI，仅在 --serve 时加载）。

- ``POST /api/rejectReasonEchoAll``：查某日全部业务的总体占比 + 各业务优化建议；
- ``POST /api/rejectReasonEchoOne``：查某日单个业务的占比表格 + 该业务优化建议；
- ``GET /api/health``：同步路由，由 FastAPI 放到线程池，不阻塞事件循环。

请求体模型必须定义在模块顶层。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from ..infra.sqlite_repository import ResultRepository
from .date_extract import get_date
from .query_service import load_summary_payload, match_business_type
from .streaming import NDJSON_MEDIA_TYPE, generate_msg, iter_ndjson_lines

if TYPE_CHECKING:
    from ..settings import Settings


class EchoRequest(BaseModel):
    user_query: str = Field(
        default="",
        description="用户问话",
        examples=["帮我查下昨天的营销复盘分析报告"],
    )


def create_app(settings: "Settings"):
    app = FastAPI(title="86_reject_reason 查询服务", version="0.5.0")
    app.state.model_client = None  # 由 web.serve_api 注入，生命周期随 uvicorn

    # 读侧启动时也保证表结构存在，并开启 WAL，避免与调度进程互相阻塞
    repo = ResultRepository(settings.sqlite_path)
    repo.ensure_schema()

    def _client():
        client = app.state.model_client
        if client is None:
            raise RuntimeError("模型客户端未初始化，请通过 python -m reject_reason --serve 启动")
        return client

    def _empty_stream(text: str):
        return StreamingResponse(
            iter_ndjson_lines(text, msg_type=5, think=False),
            media_type=NDJSON_MEDIA_TYPE,
        )

    @app.get("/api/health")
    def health():
        # 同步 def：sqlite3 是阻塞 API，交给 FastAPI 的线程池而不是占着事件循环。
        return {
            "code": 200,
            "db_path": str(settings.sqlite_path),
            "summary_rows": repo.count_rows(),
            "business_types": sorted(settings.allowed_business_types),
        }

    @app.post("/api/rejectReasonEchoAll")
    async def reject_reason_echo_all(args: EchoRequest):
        recall_date = await get_date(args.user_query, _client())
        if not recall_date:
            return _empty_stream("请指定查询日期")
        reason_stats, suggestions_by_type = await load_summary_payload(
            settings, recall_date
        )
        if not reason_stats and not suggestions_by_type:
            return _empty_stream(f"{recall_date} 暂无汇总数据")
        return StreamingResponse(
            generate_msg(reason_stats, suggestions_by_type),
            media_type=NDJSON_MEDIA_TYPE,
        )

    @app.post("/api/rejectReasonEchoOne")
    async def reject_reason_echo_one(args: EchoRequest):
        recall_date = await get_date(args.user_query, _client())
        retrieval_type = match_business_type(
            args.user_query, settings.allowed_business_types
        )
        if not recall_date or retrieval_type is None:
            types_text = "，".join(sorted(settings.allowed_business_types))
            return _empty_stream(
                f"请同时指定查询日期和业务类型，业务类型包括：{types_text}"
            )
        reason_stats, suggestions_by_type = await load_summary_payload(
            settings, recall_date, retrieval_type
        )
        if not reason_stats and not suggestions_by_type:
            return _empty_stream(f"{recall_date} / {retrieval_type} 暂无汇总数据")
        return StreamingResponse(
            generate_msg(reason_stats, suggestions_by_type, md_form=True),
            media_type=NDJSON_MEDIA_TYPE,
        )

    return app
