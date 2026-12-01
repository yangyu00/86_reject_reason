"""提示词层：显式导出，业务侧直接 import 具体常量，不再依赖动态注册与魔法下标。"""

from .base import Prompt
from .label_retarget import LABEL_RETARGET_PROMPT
from .product_opt_part import PRODUCT_OPT_PART_PROMPT
from .product_opt_sum import PRODUCT_OPT_SUM_PROMPT
from .rejection_reason import LABELS, REJECTION_REASON_PROMPT

__all__ = [
    "Prompt",
    "LABELS",
    "REJECTION_REASON_PROMPT",
    "LABEL_RETARGET_PROMPT",
    "PRODUCT_OPT_PART_PROMPT",
    "PRODUCT_OPT_SUM_PROMPT",
]
