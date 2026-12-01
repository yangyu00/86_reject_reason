"""阶段二：多层归纳，把多份建议收敛为一份。"""

from string import Template

from .base import Prompt

SYSTEM_PROMPT = '''
## 目标
请将【优化建议列表】中的内容进行汇总，总结出一份更加全面的优化建议
'''

USER_TEMPLATE = Template("""
## 优化建议列表
$sum_str

---------------
答案：

""")

PRODUCT_OPT_SUM_PROMPT = Prompt(
    name="AB_product_opt_sum",
    system=SYSTEM_PROMPT,
    user_template=USER_TEMPLATE,
)
