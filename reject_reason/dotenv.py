"""轻量 .env 加载（仅标准库，不引入 python-dotenv）。

规则：
- 读取项目根目录下的 .env；文件不存在时静默跳过。
- 支持 # 注释、空行、可选的 export 前缀、单/双引号包裹的值。
- 只补齐「当前进程尚未设置」的变量：真实环境变量始终优先，便于临时覆盖。
- 日志只记录键名，不打印任何值。
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_PATH = PROJECT_ROOT / ".env"


def parse_env_file(path: Path) -> dict[str, str]:
    """把 .env 文本解析为键值字典。"""
    if not path.is_file():
        return {}
    result: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        result[key] = value
    return result


def apply_env_file(path: Path | None = None) -> list[str]:
    """把 .env 中尚未设置的变量写入 os.environ，返回实际写入的键名列表。"""
    env_path = path or DEFAULT_ENV_PATH
    applied: list[str] = []
    for key, value in parse_env_file(env_path).items():
        if key not in os.environ:
            os.environ[key] = value
            applied.append(key)
    return applied
