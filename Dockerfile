# 86_reject_reason 运行时镜像
#
# 镜像只装依赖，不含项目源码：docker run 时由 run.sh 把整个项目挂到 /app。
# 容器以非 root 运行，用户 uid/gid 默认与生成环境当前终端一致（1000/1000，box）。
# 换机器或换用户时按需传 build-arg，例如：
#   docker build --build-arg HOST_UID=$(id -u) --build-arg HOST_GID=$(id -g) \
#                --build-arg HOST_USER=$(id -un) -t 86_reject_reason:runtime .

FROM python:3.12-slim

ARG HOST_UID=1000
ARG HOST_GID=1000
ARG HOST_USER=box

# tzdata 供 Asia/Shanghai 本地时间（调度按 19:00 触发，UTC 会差 8 小时）
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g "${HOST_GID}" "${HOST_USER}" \
    && useradd -u "${HOST_UID}" -g "${HOST_GID}" -m -s /bin/sh "${HOST_USER}" \
    && mkdir -p /app \
    && chown "${HOST_UID}:${HOST_GID}" /app

WORKDIR /app

# requirements-web.txt 内含 -r requirements.txt，两个文件都要在上下文里
COPY requirements.txt requirements-web.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements-web.txt \
    && pip install --no-cache-dir 'httpx>=0.24' \
    && rm -f /tmp/requirements.txt /tmp/requirements-web.txt

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUTF8=1 \
    TZ=Asia/Shanghai \
    HOME=/home/${HOST_USER} \
    USER=${HOST_USER}

# 非 root：与宿主机当前用户同 uid/gid，挂载卷写 output/ 不会有权限问题
USER ${HOST_UID}:${HOST_GID}

EXPOSE 8000

CMD ["python3", "-m", "reject_reason", "--serve", "--host", "0.0.0.0", "--port", "8000"]
