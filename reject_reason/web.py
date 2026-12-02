"""可选 HTTP 服务入口：查询 API 与写侧调度共用同一份 SQLite 文件。

``uvicorn`` / ``fastapi`` / ``pydantic`` 为可选依赖（``pip install -e '.[web]'``），
不安装时 ``--once`` 与调度流程完全不受影响。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .settings import Settings

logger = logging.getLogger(__name__)


async def serve_api(settings: "Settings", host: str, port: int) -> None:
    try:
        import uvicorn

        from .api.app import create_app
    except ImportError as exc:  # pragma: no cover - 取决于是否安装可选依赖
        raise RuntimeError(
            "查询 API 需要可选依赖，请执行：pip install -e '.[web]' "
            "（或 pip install -r requirements-web.txt）"
        ) from exc

    from .infra.model_client import ModelClient

    app = create_app(settings)
    async with ModelClient(settings.model, max_concurrency=settings.max_concurrency) as client:
        app.state.model_client = client
        config = uvicorn.Config(app, host=host, port=port, log_level="info")
        logger.info("查询 API 已启动: http://%s:%d （库: %s）", host, port, settings.sqlite_path)
        await uvicorn.Server(config).serve()
