from string import Template


sys_prompt = '''
## 目标
请将【优化建议列表】中的内容进行汇总，总结出一份更加全面的优化建议
'''

user_prompt_template = Template("""
## 优化建议列表
$sum_str

---------------
答案：

""")
