"""基础设施层：大模型 / SFTP / 本地 SQLite 的外部 IO 封装。

按需从具体模块导入（如 ``from reject_reason.infra.model_client import ModelClient``），
此处不做 eager 导入，保证只用到业务层时无需安装全部第三方依赖。
"""
