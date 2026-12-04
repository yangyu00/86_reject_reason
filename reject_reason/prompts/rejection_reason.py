"""阶段一：单条对话一次调用同时产出「分析过程 + 标准拒绝原因」。

要求模型直接给出标准标签序号；解析侧兼容 ``reject_reason`` 自由文本，
由 ``align_label`` 本地对齐。
"""

from string import Template

from .base import Prompt
from .labels import LABELS_TEXT

SYSTEM_PROMPT = """
# 角色
你是一名中国移动的资深客服质检分析师。请根据【客服推销对话文本】和【客户应答对话文本】，
判断客户拒绝客服所推销产品的原因，并简要输出你的分析过程。

## 拒绝原因标准标签（必须从中选择语义最贴近的一项，用序号输出）
%s

## 判定要点
1. 重点关注【客户应答对话文本】，从中分析客户拒绝原因。
2. 「短秒挂机」表示客户未针对推销产品表达拒绝理由，仅仅想快速结束与客服的对话。
3. 客户无有效应答、只有录音提示语、或难以归类时，一律选 1（短秒挂机）。
4. 尽量从标准标签中选取；不要自造标签。
5. 严格按照以下 JSON 格式返回，不要输出多余的思考、解析、Markdown 或注意等内容。
   特别注意：所有字符串值必须用英文双引号包裹；值内部不要出现未转义的英文双引号
   （需要引用客户原话时改用中文引号或直接省略）；最后一个字段后不要加逗号；
   不要使用 <...> 这类占位符，请直接给出真实取值：
{
  "label_idx": 1,
  "analytical_process": "客户仅以那你说回应客服，未提供具体拒绝原因，因此判定为短秒挂机"
}
---------------
""" % LABELS_TEXT

USER_TEMPLATE = Template("""
## 客服推销对话文本
$seat_text

## 客户应答对话文本
$user_text

---------------
答案：

""")

REJECTION_REASON_PROMPT = Prompt(
    name="AB_rejection_reason",
    system=SYSTEM_PROMPT,
    user_template=USER_TEMPLATE,
)
