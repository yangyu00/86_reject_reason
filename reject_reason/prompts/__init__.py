"""提示词层：纯数据，显式导出。

不再导出 ``LABEL_RETARGET_PROMPT``：标签对齐已下沉为本地纯函数 ``align_label``。
"""

from .base import Prompt
from .labels import DEFAULT_REASON, LABELS, LABELS_TEXT, align_label, to_label_index
from .product_opt_part import PRODUCT_OPT_PART_PROMPT
from .product_opt_sum import PRODUCT_OPT_SUM_PROMPT
from .rejection_reason import REJECTION_REASON_PROMPT

__all__ = [
    "Prompt",
    "LABELS",
    "LABELS_TEXT",
    "DEFAULT_REASON",
    "align_label",
    "to_label_index",
    "REJECTION_REASON_PROMPT",
    "PRODUCT_OPT_PART_PROMPT",
    "PRODUCT_OPT_SUM_PROMPT",
]
