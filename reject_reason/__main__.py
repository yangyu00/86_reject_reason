"""入口：python -m reject_reason [--all] [--once YYYYMMDD000000] [--serve] [--cleanup-only]

启动时自动读取项目根目录的 .env；已存在的进程环境变量优先，不被覆盖。
``--all`` 会同时拉起查询 API 与常驻每日调度两个独立进程（run.sh 默认模式）。
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys

from .dotenv import apply_env_file
from .infra.model_client import ModelClient
from .infra.sqlite_repository import ResultRepository
from .infra.retention import RetentionPolicy
from .infra.sftp_client import SftpGateway
from .logging_conf import configure_logging
from .scheduler import DailyScheduler
from .services.pipeline import Pipeline
from .settings import ConfigurationError, Settings

logger = logging.getLogger(__name__)

DEFAULT_SERVER_PORT = 20087


def resolve_server_port(cli_port: int | None) -> int:
    """server 监听端口优先级：命令行 --port > RR_SERVER_PORT > PORT > 默认 20087。

    在 ``apply_env_file()`` 之后调用，因此写在项目 .env 里的 RR_SERVER_PORT 同样生效。
    """
    if cli_port is not None:
        port = cli_port
    else:
        raw = os.environ.get("RR_SERVER_PORT") or os.environ.get("PORT") or ""
        if not raw.strip():
            return DEFAULT_SERVER_PORT
        try:
            port = int(raw.strip())
        except ValueError as exc:
            raise ConfigurationError(
                f"RR_SERVER_PORT / PORT 必须是整数，当前值非法：{raw!r}"
            ) from exc
    if not 1 <= port <= 65535:
        raise ConfigurationError(f"server 端口必须在 1~65535 之间，当前为 {port}")
    return port


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="客户拒绝原因每日分析与优化建议服务")
    parser.add_argument(
        "--once",
        metavar="YYYYMMDD000000",
        help="立即跑一次分析（输入需已在 inbox/，或由 SFTP 自动拉取）",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="同时启动查询 API 与常驻每日调度两个独立进程（run.sh 默认模式）",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="只启动查询 API 服务（rejectReasonEchoAll / One），需装可选依赖 [web]",
    )
    parser.add_argument("--host", default="0.0.0.0", help="--serve 监听地址，默认 0.0.0.0")
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="server 监听端口，默认取 RR_SERVER_PORT / PORT，均未设置时 20087",
    )
    parser.add_argument(
        "--cleanup-only",
        action="store_true",
        help="只执行一次保留期清理（本地 + 远端 + 汇总库），不跑分析与回传",
    )
    parser.add_argument("--log-level", default="INFO", help="日志级别，默认 INFO")
    parser.add_argument(
        "--env-file", default=None, metavar="PATH",
        help="指定 .env 路径（默认读项目根目录的 .env）",
    )
    parser.add_argument(
        "--no-env-file", action="store_true",
        help="完全忽略 .env，只使用进程环境变量",
    )
    args = parser.parse_args(argv)
    if args.all and (args.serve or args.once or args.cleanup_only):
        parser.error("--all 不能与 --serve / --once / --cleanup-only 同时使用")
    if args.serve and (args.once or args.cleanup_only):
        parser.error("--serve 不能与 --once / --cleanup-only 同时使用")
    return args


def build_pipeline(
    settings: Settings, client: ModelClient, sftp: SftpGateway | None = None
) -> Pipeline:
    return Pipeline(
        settings=settings,
        client=client,
        sftp=sftp or SftpGateway(settings),
        repository=ResultRepository(settings.sqlite_path),
    )


async def run(
    settings: Settings,
    once: str | None,
    cleanup_only: bool = False,
    serve: bool = False,
    host: str = "0.0.0.0",
    port: int = DEFAULT_SERVER_PORT,
) -> None:
    settings.ensure_directories()

    if serve:
        from .web import serve_api

        await serve_api(settings, host, port)
        return

    sftp = SftpGateway(settings)
    cleanup = RetentionPolicy(settings, sftp)

    if cleanup_only:
        await asyncio.to_thread(cleanup.cleanup)
        return

    async with ModelClient(settings.model, max_concurrency=settings.max_concurrency) as client:
        pipeline = build_pipeline(settings, client, sftp)
        if once:
            try:
                result = await pipeline.run(once)
                logger.info("单次任务完成: %s", result.metrics)
            finally:
                await asyncio.to_thread(cleanup.cleanup)
        else:
            await asyncio.to_thread(cleanup.cleanup)
            await DailyScheduler(settings, pipeline).run()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    configure_logging(args.log_level)

    if not args.no_env_file:
        from pathlib import Path

        loaded = apply_env_file(Path(args.env_file) if args.env_file else None)
        logger.info("已从 .env 加载 %d 项配置", len(loaded))
    else:
        logger.info("已跳过 .env，仅使用进程环境变量")

    try:
        port = resolve_server_port(args.port)
    except ConfigurationError as exc:
        print(f"配置错误: {exc}", file=sys.stderr)
        return 2

    if args.all:
        # 父进程已把 .env 注入 os.environ，子进程继承即可；透传 --env-file /
        # --no-env-file 保证父子两侧的配置口径完全一致。
        from .supervisor import run_all

        extra: list[str] = []
        if args.no_env_file:
            extra.append("--no-env-file")
        if args.env_file:
            extra.extend(["--env-file", args.env_file])
        logger.info("一键启动：server 端口 %d，另起常驻每日调度进程", port)
        return run_all(args.host, port, args.log_level, extra)

    try:
        settings = Settings.from_env()
        # 查询 API 只读本地库 + 调模型抽日期，不需要 SFTP 凭据
        settings.validate(
            strict=not args.cleanup_only,
            require_sftp=not args.serve,
        )
    except ConfigurationError as exc:
        print(f"配置错误: {exc}", file=sys.stderr)
        return 2
    try:
        asyncio.run(
            run(
                settings,
                args.once if not args.cleanup_only else None,
                args.cleanup_only,
                args.serve,
                args.host,
                port,
            )
        )
    except RuntimeError as exc:
        print(f"启动失败: {exc}", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
