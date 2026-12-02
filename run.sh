#!/usr/bin/env bash
# 用挂载整个项目的方式运行 86_reject_reason 容器。
# 详细用法见同目录 how_to_run.txt。
set -euo pipefail

IMAGE="${IMAGE:-86_reject_reason:runtime}"
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
HOST_UID="$(id -u)"
HOST_GID="$(id -g)"
PORT="${PORT:-8000}"
DETACH="${DETACH:-0}"

usage() {
    cat <<'EOF'
用法: ./run.sh [模式] [参数]              （详见 how_to_run.txt）

  serve               启动查询 API（默认，端口由 PORT 指定，默认 8000）
  once YYYYMMDD000000 立即跑一次分析
  schedule            常驻每日调度（19:00 触发）
  cleanup             只执行一次保留期清理
  test                运行项目离线回归测试
  shell               进入容器 /bin/sh（调试用）
  help                显示本帮助

环境变量:
  IMAGE=...    镜像名，默认 86_reject_reason:runtime
  PORT=8000    serve 模式宿主机/容器内端口
  DETACH=1     后台运行（docker run -d）

示例:
  ./run.sh
  PORT=8080 DETACH=1 ./run.sh serve
  ./run.sh once 20261201000000
EOF
}

MODE="${1:-serve}"
if [[ $# -gt 0 ]]; then shift; fi

case "$MODE" in
    serve|api)
        CMD=(python3 -m reject_reason --serve --host 0.0.0.0 --port "$PORT")
        PORTS=(-p "${PORT}:${PORT}")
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

echo "镜像 : $IMAGE"
echo "挂载 : $PROJECT_ROOT -> /app （整个项目）"
echo "用户 : ${HOST_UID}:${HOST_GID} （非 root，与当前终端一致）"
echo "命令 : ${CMD[*]}"
if [[ ${#PORTS[@]} -gt 0 ]]; then
    echo "端口 : ${PORT} -> ${PORT}"
fi
exec docker run "${DOCKER_ARGS[@]}" "$IMAGE" "${CMD[@]}"
