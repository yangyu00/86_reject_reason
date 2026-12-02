"""汇总结果入库：一次连接批量写 ABtext，单条失败只记日志不拖垮其余业务。"""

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

    def _connect(self):
        return pymysql.connect(
            host=self.settings.host,
            port=self.settings.port,
            user=self.settings.user,
            password=self.settings.password,
            database=self.settings.database,
            charset=self.settings.charset,
            cursorclass=pymysql.cursors.DictCursor,
        )

    def save(self, record: SummaryRecord) -> None:
        self.save_all([record])

    def save_all(self, records: list[SummaryRecord]) -> int:
        """一次连接写完当日全部业务的汇总；返回成功写入条数。"""
        if not records:
            return 0
        conn = self._connect()
        written = 0
        try:
            with conn.cursor() as cursor:
                cursor.execute(CREATE_TABLE_SQL)
                for record in records:
                    try:
                        cursor.execute(
                            INSERT_SQL,
                            (record.date, record.business_type, record.number, record.text),
                        )
                        conn.commit()
                        written += 1
                        logger.info(
                            "入库成功: %s / %s / %s 条",
                            record.date, record.business_type, record.number,
                        )
                    except pymysql.Error:
                        conn.rollback()
                        logger.exception(
                            "入库失败，跳过该业务: %s / %s", record.date, record.business_type
                        )
        finally:
            conn.close()
        return written
