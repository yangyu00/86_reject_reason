"""入口：python -m reject_reason [--once YYYYMMDD000000] [--log-level INFO]"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from .infra.model_client import ModelClient
from .infra.mysql_repository import ResultRepository
from .infra.sftp_client import SftpGateway
from .logging_conf import configure_logging
from .scheduler import DailyScheduler
from .services.pipeline import Pipeline
from .settings import ConfigurationError, Settings

logger = logging.getLogger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="客户拒绝原因每日分析与优化建议服务")
    parser.add_argument(
        "--once",
        metavar="YYYYMMDD000000",
        help="立即跑一次分析（输入文件需已备在本地），不进入每日调度",
    )
    parser.add_argument("--log-level", default="INFO", help="日志级别，默认 INFO")
    return parser.parse_args(argv)


def build_pipeline(settings: Settings, client: ModelClient) -> Pipeline:
    return Pipeline(
        settings=settings,
        client=client,
        sftp=SftpGateway(settings),
        repository=ResultRepository(settings.mysql),
    )


async def run(settings: Settings, once: str | None) -> None:
    settings.ensure_directories()
    async with ModelClient(settings.model) as client:
        pipeline = build_pipeline(settings, client)
        if once:
            result = await pipeline.run(once)
            logger.info("单次任务完成: %s", result)
        else:
            await DailyScheduler(settings, pipeline).run()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    configure_logging(args.log_level)
    try:
        settings = Settings.from_env()
        settings.validate()
    except ConfigurationError as exc:
        print(f"配置错误: {exc}", file=sys.stderr)
        return 2
    asyncio.run(run(settings, args.once))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
