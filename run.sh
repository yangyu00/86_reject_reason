#!/usr/bin/env bash
# 用挂载整个项目的方式运行 86_reject_reason 容器。
# 默认后台（DETACH=1）拉起 server 与常驻每日调度，不占用当前终端；
# 显式 DETACH=0 可回到前台；详细用法见 how_to_run.txt。
set -euo pipefail

IMAGE="${IMAGE:-86_reject_reason:runtime}"
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
HOST_UID="$(id -u)"
HOST_GID="$(id -g)"

# 默认后台运行，不占终端。显式传 DETACH=0 可临时回前台看实时日志。
# 一次性任务 / 交互调试（once、cleanup、test、shell）在未显式指定时仍保持前台，
# 否则看不到执行结果，shell 也会因缺少 stdin 立即退出。
if [[ -n "${DETACH:-}" ]]; then
    DETACH_EXPLICIT=1
else
    DETACH_EXPLICIT=0
fi
DETACH="${DETACH:-1}"
if [[ "$DETACH" != "0" && "$DETACH" != "1" ]]; then
    echo "错误: DETACH 只能是 0（前台）或 1（后台），当前值 '$DETACH'" >&2
    exit 2
fi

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

  all                 默认：后台同时启动 server 与常驻每日调度（两个独立进程）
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
  DETACH=1                     后台运行（默认，docker run -d，不占用终端）
  DETACH=0                     前台运行（占用终端，实时日志；Ctrl+C 联动停止子进程）

端口也可写进项目根目录的 .env：RR_SERVER_PORT=20087
优先级：命令行环境变量 > .env > 默认值 20087。
once / cleanup / test / shell 未显式设置 DETACH 时自动保持前台。

示例:
  ./run.sh                              # 默认 all，后台：server(20087) + 常驻每日调度
  RR_SERVER_PORT=8080 ./run.sh          # 换端口，仍后台
  DETACH=0 ./run.sh all                 # 临时回前台看实时日志
  ./run.sh serve                        # 只起 server，后台
  ./run.sh schedule                     # 只起调度，后台
  ./run.sh once 20261201000000          # 自动前台，跑完退出
  ./run.sh shell                        # 自动前台，保留交互 stdin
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

# 未显式指定 DETACH 时，一次性任务与交互调试保持前台
if [[ "$DETACH_EXPLICIT" == "0" ]]; then
    case "$MODE" in
        once|cleanup|test|shell) DETACH=0 ;;
    esac
fi

DOCKER_ARGS=(
    --rm
    --name 86_reject_reason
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
if [[ "$DETACH" == "1" ]]; then
    echo "运行 : 后台（DETACH=1，不占用终端）"
else
    echo "运行 : 前台（DETACH=0，占用终端；Ctrl+C 联动停止子进程）"
fi

if [[ "$DETACH" == "1" ]]; then
    # 不用 exec：需要拿到容器 ID 并打印后续管理命令
    CONTAINER_ID="$(docker run "${DOCKER_ARGS[@]}" "$IMAGE" "${CMD[@]}")"
    echo "容器ID: $CONTAINER_ID"
    echo "看日志: docker logs -f $CONTAINER_ID"
    echo "停服务: docker stop $CONTAINER_ID   （--rm 会自动清理容器）"
    exit 0
fi
exec docker run "${DOCKER_ARGS[@]}" "$IMAGE" "${CMD[@]}"
