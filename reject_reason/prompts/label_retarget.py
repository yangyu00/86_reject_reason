"""阶段一：把模型自由标签重定位到标准标签序号。"""

from string import Template

from .base import Prompt

SYSTEM_PROMPT = '''
## 目标
请从[标签列表]中挑选出语义上最接近[输入标签]的一个，将其序号输出

# 注意
1.  严格按照以下json格式进行返回，不要输出多余的思考、解析或注意等内容：
{
   "label_idx": <number>
}
答案示例如下:
{
   "label_idx": "1"
}
'''

USER_TEMPLATE = Template("""
## 标签列表
$output_labels

## 输入标签
$input_label
---------------

答案：

""")

LABEL_RETARGET_PROMPT = Prompt(
    name="label_retarget",
    system=SYSTEM_PROMPT,
    user_template=USER_TEMPLATE,
)
