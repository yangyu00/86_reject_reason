"""提示词值对象。"""

from __future__ import annotations

from dataclasses import dataclass
from string import Template


@dataclass(frozen=True)
class Prompt:
    name: str
    system: str
    user_template: Template

    def render(self, **kwargs: str) -> str:
        """渲染用户提示词；模板变量由各提示词模块自身定义。"""
        return self.user_template.substitute(kwargs)
