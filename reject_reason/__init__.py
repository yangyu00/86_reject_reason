"""客服外呼「客户拒绝原因」每日分析服务。

分层：settings/models → prompts → infra → services → scheduler/__main__。
阶段一 20 小时硬截止后按已处理部分交付 WA0233，并继续阶段二。
"""

__version__ = "0.5.0"
