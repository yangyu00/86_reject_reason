#!/usr/bin/env bash
# 用挂载整个项目的方式运行 86_reject_reason 容器。
# 默认后台（DETACH=1）拉起 server 与常驻每日调度，不占用当前终端；
# 显式 DETACH=0 可回到前台；详细用法见 how_to_run.txt。
#
# 相对原版的关键改动（针对「启动秒退后日志随容器被删」）：
#   * 固定容器名 --name 86_reject_reason
#   * 后台模式不再加 --rm：秒退时保留容器，docker logs 可随时查
#   * 启动后自检一次；若已退出，自动打印日志、归档到 output/run.log、失败则保留现场
#   * 新增 logs / stop 子命令；stop 会先归档日志再删除容器
#   * 再次启动时，若发现上次退出的容器，先归档其日志再清理，不挡重启
set -euo pipefail

IMAGE="${IMAGE:-86_reject_reason:runtime}"
CONTAINER_NAME="${CONTAINER_NAME:-86_reject_reason}"
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
HOST_UID="$(id -u)"
HOST_GID="$(id -g)"
# 日志落在挂载卷里，容器删掉也还在；output/ 已被 .gitignore 与清理正则排除
LOG_FILE="${RR_RUN_LOG:-${PROJECT_ROOT}/output/run.log}"
# 归档日志上限：超过后只保留后半段，避免每次 stop/重启都无限追加
RUN_LOG_MAX_BYTES="${RUN_LOG_MAX_BYTES:-20971520}"   # 20 MiB
# 容器 json-file 日志轮转（默认驱动）；daemon 使用其它日志驱动时可设 DOCKER_LOG_LIMIT=0
DOCKER_LOG_LIMIT="${DOCKER_LOG_LIMIT:-1}"
DOCKER_LOG_MAX_SIZE="${DOCKER_LOG_MAX_SIZE:-10m}"
DOCKER_LOG_MAX_FILE="${DOCKER_LOG_MAX_FILE:-3}"
# 长驻进程意外退出后自动拉起；一次性任务不用
RESTART_POLICY="${RESTART_POLICY:-unless-stopped}"
# 后台启动后等待几秒做「秒退检测」，0 表示关闭自检
STARTUP_CHECK_SECONDS="${STARTUP_CHECK_SECONDS:-3}"

if ! [[ "$STARTUP_CHECK_SECONDS" =~ ^[0-9]+$ ]]; then
    echo "错误: STARTUP_CHECK_SECONDS 只能是非负整数，当前值 '$STARTUP_CHECK_SECONDS'" >&2
    exit 2
fi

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

# 把容器 stdout/stderr 追加到挂载卷里的持久文件（带时间戳，含 stdout + stderr）
archive_logs() {
    mkdir -p "$(dirname -- "$LOG_FILE")" 2>/dev/null || {
        echo "警告: 无法创建日志目录 $(dirname -- "$LOG_FILE")" >&2
        return 0
    }
    {
        printf '\n===== %s  container=%s =====\n' "$(date '+%Y-%m-%d %H:%M:%S %z')" "$CONTAINER_NAME"
        docker logs --timestamps "$CONTAINER_NAME" 2>&1 || true
    } >> "$LOG_FILE" || echo "警告: 日志归档写入失败: $LOG_FILE" >&2
    trim_run_log
}

trim_run_log() {
    [[ -f "$LOG_FILE" ]] || return 0
    local size keep
    size="$(stat -c %s "$LOG_FILE" 2>/dev/null || printf '0')"
    if ! [[ "$size" =~ ^[0-9]+$ ]] || (( size <= RUN_LOG_MAX_BYTES )); then
        return 0
    fi
    keep=$(( RUN_LOG_MAX_BYTES / 2 ))
    if tail -c "$keep" "$LOG_FILE" > "${LOG_FILE}.trim" 2>/dev/null \
        && mv -f "${LOG_FILE}.trim" "$LOG_FILE" 2>/dev/null; then
        echo "归档日志超过 ${RUN_LOG_MAX_BYTES} 字节，已保留最近 ${keep} 字节: $LOG_FILE" >&2
    else
        rm -f "${LOG_FILE}.trim" 2>/dev/null || true
    fi
}

# 处理同名残留容器：running 直接拒绝；exited 先归档日志再清理，保证不丢证据、不挡重启
prepare_name() {
    docker inspect "$CONTAINER_NAME" >/dev/null 2>&1 || return 0
    local state code
    state="$(docker inspect -f '{{.State.Status}}' "$CONTAINER_NAME" 2>/dev/null || echo unknown)"
    if [[ "$state" == "running" ]]; then
        echo "错误: 容器 $CONTAINER_NAME 正在运行；用 ./run.sh logs 看日志，或 ./run.sh stop 停止后重试" >&2
        exit 1
    fi
    code="$(docker inspect -f '{{.State.ExitCode}}' "$CONTAINER_NAME" 2>/dev/null || echo '?')"
    archive_logs
    echo "发现上次退出的容器（status=$state, exit=$code），日志已归档到 $LOG_FILE，清理后继续启动"
    docker rm -f "$CONTAINER_NAME" >/dev/null || true
}

usage() {
    cat <<'EOF'
用法: ./run.sh [模式] [参数]              （详见 how_to_run.txt）

  all                 默认：后台同时启动 server 与常驻每日调度（两个独立进程）
  serve               只启动查询 API（server）
  once YYYYMMDD000000 立即跑一次分析
  schedule            只启动常驻每日调度（按 RR_UPDATE_HOUR:00 触发，本部署 18:00）
  cleanup             只执行一次保留期清理
  test                运行项目离线回归测试
  shell               进入容器 /bin/sh（调试用）
  logs                跟踪容器日志（docker logs -f，不停止容器）
  stop                归档日志后停止并删除容器（释放容器名）
  help                显示本帮助

环境变量:
  IMAGE=...                    镜像名，默认 86_reject_reason:runtime
  CONTAINER_NAME=...           容器名，默认 86_reject_reason
  RR_SERVER_PORT=20087         server 监听端口，默认 20087
  PORT=...                     RR_SERVER_PORT 的兼容别名（RR_SERVER_PORT 优先）
  DETACH=1                     后台运行（默认，docker run -d）
  DETACH=0                     前台运行（占用终端，实时日志；退出即自动清理容器）
  STARTUP_CHECK_SECONDS=3      后台启动后的秒退检测等待秒数，0 = 关闭
  RR_RUN_LOG=...               日志归档路径，默认 <项目根>/output/run.log
  RUN_LOG_MAX_BYTES=20971520   归档日志上限，超过后只保留最近一半
  RESTART_POLICY=unless-stopped 长驻容器退出后的重启策略（no = 关闭）
  DOCKER_LOG_LIMIT=1           1=限制容器 json-file 日志；非 json-file 驱动设 0
  DOCKER_LOG_MAX_SIZE=10m      容器单份日志上限
  DOCKER_LOG_MAX_FILE=3        容器日志保留份数

后台模式不使用 --rm：启动失败时容器与日志都会保留，可直接
  docker logs 86_reject_reason / ./run.sh logs / less output/run.log
排查完用 ./run.sh stop 清理；下次直接 ./run.sh 会自动归档旧容器日志并重启。

示例:
  ./run.sh                              # 默认 all，后台：server(20087) + 常驻每日调度
  DETACH=0 ./run.sh all                 # 前台复现启动错误，日志直接打终端
  ./run.sh logs                         # 看启动失败原因
  ./run.sh stop                         # 归档日志并清理，然后改 .env 重新 ./run.sh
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
    logs)
        if ! docker inspect "$CONTAINER_NAME" >/dev/null 2>&1; then
            echo "容器 $CONTAINER_NAME 不存在（可能已被 --rm 清理）；持久日志见 $LOG_FILE" >&2
            exit 1
        fi
        echo "跟踪 $CONTAINER_NAME 日志（Ctrl+C 只退出跟踪，不会停容器）"
        exec docker logs -f "$CONTAINER_NAME"
        ;;
    stop|rm)
        if docker inspect "$CONTAINER_NAME" >/dev/null 2>&1; then
            archive_logs
            docker rm -f "$CONTAINER_NAME"
            echo "已停止并删除容器 $CONTAINER_NAME；日志归档: $LOG_FILE"
        else
            echo "容器 $CONTAINER_NAME 不存在（可能已被 --rm 清理）；持久日志见 $LOG_FILE"
        fi
        exit 0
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

prepare_name

DOCKER_ARGS=(
    --name "$CONTAINER_NAME"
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
    # 不加 --rm：秒退时 Docker 会把容器连同 json-file 日志一起删掉，等于毁掉唯一线索
    DOCKER_ARGS+=(-d)
    # 长驻模式：进程意外退出自动拉起，且 docker 日志按大小轮转，避免无限增长。
    # 一次性任务（once / cleanup / test / shell）不加重启策略，跑完即止。
    case "$MODE" in
        all|both|serve|api|schedule)
            DOCKER_ARGS+=(--restart "$RESTART_POLICY")
            if [[ "$DOCKER_LOG_LIMIT" == "1" ]]; then
                DOCKER_ARGS+=(
                    --log-opt "max-size=${DOCKER_LOG_MAX_SIZE}"
                    --log-opt "max-file=${DOCKER_LOG_MAX_FILE}"
                )
            fi
            ;;
    esac
else
    # 前台模式日志直接打终端，无需留容器；退出即由 Docker 自动清理
    DOCKER_ARGS+=(--rm -i)
    if [[ -t 0 ]]; then
        DOCKER_ARGS+=(-t)
    fi
fi

echo "模式 : $MODE"
echo "容器 : $CONTAINER_NAME"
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
    echo "运行 : 后台（失败时保留容器与日志，不自动删除）"
else
    echo "运行 : 前台（DETACH=0，占用终端；Ctrl+C 联动停止子进程）"
fi

if [[ "$DETACH" == "1" ]]; then
    if ! CONTAINER_ID="$(docker run "${DOCKER_ARGS[@]}" "$IMAGE" "${CMD[@]}")"; then
        echo "错误: docker run 创建容器失败（镜像 $IMAGE 是否存在？端口 ${PORT_VALUE} 是否被占用？）" >&2
        exit 1
    fi
    echo "容器ID: $CONTAINER_ID"

    if [[ "$STARTUP_CHECK_SECONDS" != "0" ]]; then
        sleep "$STARTUP_CHECK_SECONDS"
        restarts="$(docker inspect -f '{{.RestartCount}}' "$CONTAINER_NAME" 2>/dev/null || echo 0)"
        if [[ "$restarts" =~ ^[0-9]+$ ]] && (( restarts > 0 )); then
            echo "警告: 容器已自动重启 ${restarts} 次（可能处于崩溃循环），请查 ./run.sh logs" >&2
        fi
        state="$(docker inspect -f '{{.State.Status}}' "$CONTAINER_NAME" 2>/dev/null || echo missing)"
        if [[ "$state" != "running" && "$state" != "missing" ]]; then
            code="$(docker inspect -f '{{.State.ExitCode}}' "$CONTAINER_NAME" 2>/dev/null || echo '?')"
            archive_logs
            echo "----- 启动日志（已归档到 $LOG_FILE）-----"
            docker logs "$CONTAINER_NAME" 2>&1 || true
            echo "------------------------------------------"
            if [[ "$code" != "0" ]]; then
                echo "启动失败（exit=$code），容器已保留为 $CONTAINER_NAME" >&2
                echo "排查: docker logs $CONTAINER_NAME | ./run.sh logs | less $LOG_FILE" >&2
                echo "清理: ./run.sh stop" >&2
                exit 1
            fi
            echo "容器已正常结束（exit=0），自动清理"
            docker rm -f "$CONTAINER_NAME" >/dev/null || true
            exit 0
        fi
    fi

    echo "看日志: docker logs -f $CONTAINER_NAME   （或 ./run.sh logs）"
    echo "日志归档: $LOG_FILE （stop 时写入，容器删除后仍可查）"
    echo "停服务: ./run.sh stop   （归档日志后删除容器，释放容器名）"
    exit 0
fi
exec docker run "${DOCKER_ARGS[@]}" "$IMAGE" "${CMD[@]}"
