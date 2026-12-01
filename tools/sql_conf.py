from datetime import datetime
import pymysql
from config import mysql_config

db_config = {**mysql_config, "cursorclass": pymysql.cursors.DictCursor}


CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS `ABtext` (
`id` int AUTO_INCREMENT PRIMARY KEY,
`date` date NOT NULL,
`type` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
`number` int NOT NULL,
`text` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
"""


def save_result(insert_data):
    print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} \n"
          f"***********************************sql_save_start************************************", flush=True)

    conn = None
    try:
        conn = pymysql.connect(**db_config)
        with conn.cursor() as cursor:
            cursor.execute(CREATE_TABLE_SQL)

            insert_sql = """
            INSERT INTO ABtext (date, type, number, text)
            VALUES (%s, %s, %s, %s)
            """

            cursor.execute(insert_sql, insert_data)
            conn.commit()
            print(f"数据插入成功: {insert_data}", flush=True)

    except pymysql.Error as e:
        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"数据库错误: {e}", flush=True)
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()
        print("***********************************sql_save_over************************************")


if __name__ == "__main__":
    insert_data = ("20251010", "修复", 5000, "hello")
    save_result(insert_data)
