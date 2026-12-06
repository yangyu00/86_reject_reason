"""读侧查询层：两个 Echo 接口的路由、查询、解析与 NDJSON 流式输出。

与写侧共用同一份本地 SQLite 库（``Settings.sqlite_path``）和同一份 ``daily_rejection_summary`` 契约：
写侧产出 ``占比分布 + =*80 + 优化建议``，本层负责反向解析并流式返回。

按需从具体模块导入；FastAPI 仅在 ``--serve`` 时由 ``web.serve_api`` 加载。
"""
