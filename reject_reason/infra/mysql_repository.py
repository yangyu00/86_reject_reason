"""汇总结果入库：参数化写入，异常向上抛出由业务层决定如何处理。"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import pymysql

from ..models import SummaryRecord
from ..settings import MysqlSettings

logger = logging.getLogger(__name__)

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS `ABtext` (
`id` int AUTO_INCREMENT PRIMARY KEY,
`date` date NOT NULL,
`type` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
`number` int NOT NULL,
`text` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
"""

INSERT_SQL = "INSERT INTO ABtext (date, type, number, text) VALUES (%s, %s, %s, %s)"


@dataclass(frozen=True)
class ResultRepository:
    settings: MysqlSettings

    def save(self, record: SummaryRecord) -> None:
        conn = pymysql.connect(
            host=self.settings.host,
            port=self.settings.port,
            user=self.settings.user,
            password=self.settings.password,
            database=self.settings.database,
            charset=self.settings.charset,
            cursorclass=pymysql.cursors.DictCursor,
        )
        try:
            with conn.cursor() as cursor:
                cursor.execute(CREATE_TABLE_SQL)
                cursor.execute(
                    INSERT_SQL,
                    (record.date, record.business_type, record.number, record.text),
                )
            conn.commit()
            logger.info("入库成功: %s / %s / %s 条", record.date, record.business_type, record.number)
        except pymysql.Error:
            conn.rollback()
            raise
        finally:
            conn.close()
