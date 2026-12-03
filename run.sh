#!/usr/bin/env bash
# 用挂载整个项目的方式运行 86_reject_reason 容器。
# 默认一条命令同时拉起 server 与常驻每日调度两个进程；详细用法见 how_to_run.txt。
set -euo pipefail

IMAGE="${IMAGE:-86_reject_reason:runtime}"
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
HOST_UID="$(id -u)"
HOST_GID="$(id -g)"
DETACH="${DETACH:-0}"

# server 端口优先级：显式环境变量 RR_SERVER_PORT / PORT > 项目 .env > 默认 20087。
# docker -p 映射必须在启动时确定端口，因此这里也回退读取 .env 中的同名键；
# 容器内统一以 RR_SERVER_PORT 下发，Python 侧按同一优先级解析，映射与监听始终一致。
resolve_server_port() {
    if [[ -n "${RR_SERVER_PORT:-}" ]]; then
        printf '%s' "$RR_SERVER_PORT"
        return
    fi
    if [[ -n "${PORT:-}" ]]; then
        printf '%s' "$PORT"
        return
    fi
    local env_file="$PROJECT_ROOT/.env" value=""
    if [[ -f "$env_file" ]]; then
        value="$(sed -n 's/^[[:space:]]*\(export[[:space:]]\+\)\?RR_SERVER_PORT[[:space:]]*=[[:space:]]*//p' "$env_file" | tail -n 1)"
        value="${value%%#*}"
        value="${value//\"/}"
        value="${value//\'/}"
        value="$(printf '%s' "$value" | tr -d '[:space:]')"
        if [[ -n "$value" ]]; then
            printf '%s' "$value"
            return
        fi
    fi
    printf '20087'
}

PORT_VALUE="$(resolve_server_port)"
if ! [[ "$PORT_VALUE" =~ ^[0-9]+$ ]]; then
    echo "错误: server 端口非法 '$PORT_VALUE'（应为 1~65535 的整数）" >&2
    exit 2
fi
PORT_NUM=$((10#$PORT_VALUE))
if (( PORT_NUM < 1 || PORT_NUM > 65535 )); then
    echo "错误: server 端口非法 '$PORT_VALUE'（应为 1~65535 的整数）" >&2
    exit 2
fi

usage() {
    cat <<'EOF'
用法: ./run.sh [模式] [参数]              （详见 how_to_run.txt）

  all                 默认：同时启动 server 与常驻每日调度（两个独立进程）
  serve               只启动查询 API（server）
  once YYYYMMDD000000 立即跑一次分析
  schedule            只启动常驻每日调度（19:00 触发）
  cleanup             只执行一次保留期清理
  test                运行项目离线回归测试
  shell               进入容器 /bin/sh（调试用）
  help                显示本帮助

环境变量:
  IMAGE=...                    镜像名，默认 86_reject_reason:runtime
  RR_SERVER_PORT=20087         server 监听端口，默认 20087
  PORT=...                     RR_SERVER_PORT 的兼容别名（RR_SERVER_PORT 优先）
  DETACH=1                     后台运行（docker run -d）

端口也可写进项目根目录的 .env：RR_SERVER_PORT=20087
优先级：命令行环境变量 > .env > 默认值 20087。

示例:
  ./run.sh                              # 默认 all：server(20087) + 常驻每日调度
  RR_SERVER_PORT=8080 ./run.sh          # 换端口
  PORT=8080 DETACH=1 ./run.sh all       # 后台运行
  ./run.sh serve                        # 只起 server
  ./run.sh schedule                     # 只起调度
  ./run.sh once 20261201000000
EOF
}

MODE="${1:-all}"
if [[ $# -gt 0 ]]; then shift; fi

case "$MODE" in
    all|both)
        CMD=(python3 -m reject_reason --all --host 0.0.0.0)
        PORTS=(-p "${PORT_VALUE}:${PORT_VALUE}")
        ;;
    serve|api)
        CMD=(python3 -m reject_reason --serve --host 0.0.0.0 --port "$PORT_VALUE")
        PORTS=(-p "${PORT_VALUE}:${PORT_VALUE}")
        ;;
    once)
        if [[ $# -lt 1 ]]; then
            echo "错误: once 模式需要日期参数，例如 ./run.sh once 20261201000000" >&2
            usage >&2
            exit 2
        fi
        CMD=(python3 -m reject_reason --once "$1")
        PORTS=()
        ;;
    schedule)
        CMD=(python3 -m reject_reason)
        PORTS=()
        ;;
    cleanup)
        CMD=(python3 -m reject_reason --cleanup-only)
        PORTS=()
        ;;
    test)
        CMD=(python3 -m unittest discover -s tests -v)
        PORTS=()
        ;;
    shell)
        CMD=(/bin/sh)
        PORTS=()
        ;;
    help|-h|--help)
        usage
        exit 0
        ;;
    *)
        echo "错误: 未知模式 '$MODE'" >&2
        usage >&2
        exit 2
        ;;
esac

DOCKER_ARGS=(
    --rm
    --user "${HOST_UID}:${HOST_GID}"
    -v "${PROJECT_ROOT}:/app"
    -w /app
    -e PYTHONUNBUFFERED=1
    -e PYTHONDONTWRITEBYTECODE=1
    -e TZ=Asia/Shanghai
    -e "RR_SERVER_PORT=${PORT_VALUE}"
    "${PORTS[@]}"
)

if [[ "$DETACH" == "1" ]]; then
    DOCKER_ARGS+=(-d)
else
    DOCKER_ARGS+=(-i)
    if [[ -t 0 ]]; then
        DOCKER_ARGS+=(-t)
    fi
fi

echo "模式 : $MODE"
echo "镜像 : $IMAGE"
echo "挂载 : $PROJECT_ROOT -> /app （整个项目）"
echo "用户 : ${HOST_UID}:${HOST_GID} （非 root，与当前终端一致）"
echo "命令 : ${CMD[*]}"
if [[ ${#PORTS[@]} -gt 0 ]]; then
    echo "端口 : ${PORT_VALUE} -> ${PORT_VALUE} （RR_SERVER_PORT）"
fi
if [[ "$MODE" == "all" || "$MODE" == "both" ]]; then
    echo "进程 : server + 常驻每日调度（两个独立子进程，由父进程看护）"
fi
exec docker run "${DOCKER_ARGS[@]}" "$IMAGE" "${CMD[@]}"
