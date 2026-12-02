"""28 类标准拒绝原因标签 + 本地对齐（不再为对齐标签单独调一次模型）。

旧实现每条记录调用两次模型：先出自由文本拒绝原因，再调一次「标签重定位」把自由文本
映射到标准标签。现在阶段一提示词直接要求输出 ``label_idx``，本地用 ``align_label``
映射；模型若仍返回旧格式的自由文本，也用子串 / 模糊匹配兜底，不再产生第二次调用。
"""

from __future__ import annotations

import difflib

LABELS = (
    "短秒挂机",
    "表示流量够用",
    "表示价格太贵不划算/不合适",
    "表示号码/流量很少使用",
    "表示还想要用以前业务/当前业务",
    "表示客户存在多个号卡",
    "表示改套餐/取消业务意向",
    "表示再考虑一下或有需要(以后/到期)再说",
    "表示对来电反感不耐烦",
    "表示家里单位有网/疑似有网",
    "表示手机/宽带老人再用",
    "表示听不清",
    "表示当前有事情在忙",
    "表示存在转网/换卡销号倾向",
    "表示去线下营业厅咨询",
    "表示不信任",
    "表示听不懂",
    "表示对宽带/网速不满",
    "表示偏好不限量",
    "表示已经改了套餐/业务",
    "表示非机主再用/单位卡",
    "表示该卡是校园卡或客户为校园客户",
    "表示在外地",
    "表示当前已有副卡",
    "表示只考虑多一些通话时长",
    "表示不需要副卡",
    "表示不需要定向流量/偏好通用流量/副卡流量",
    "表示新换机",
)

DEFAULT_REASON = LABELS[0]

LABELS_TEXT = "\n".join(f"{index + 1}. {label}" for index, label in enumerate(LABELS))


def to_label_index(value: object) -> int:
    """把模型返回的序号容错转成 int；非法返回 0。"""
    try:
        return int(str(value).strip())
    except (TypeError, ValueError, AttributeError):
        return 0


def align_label(raw: str = "", label_idx: object = None) -> str:
    """把 ``label_idx`` 或自由文本对齐到 28 类标准标签。

    优先级：合法序号 → 文本精确命中 → 子串包含 → difflib 模糊匹配 → 默认「短秒挂机」。
    全过程纯本地计算，零模型调用、零网络开销。
    """
    index = to_label_index(label_idx)
    if 1 <= index <= len(LABELS):
        return LABELS[index - 1]

    text = (raw or "").strip()
    if not text:
        return DEFAULT_REASON
    if text in LABELS:
        return text
    for label in LABELS:
        if label in text or text in label:
            return label
    close = difflib.get_close_matches(text, LABELS, n=1, cutoff=0.6)
    return close[0] if close else DEFAULT_REASON
