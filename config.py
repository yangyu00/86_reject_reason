import os

UPDATE_HOUR = 19  # 下午7点开始处理文件
INPUT_PREFIX = "F09174"
OUTPUT_PREFIX_CSV = "WA0233"
OUTPUT_PREFIX_TXT = "WA0235"

LOCAL_INPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "avl_origin")
LOCAL_OUTPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
REMOTE_INPUT_DIR = "/ftpdata2/data_reverse/wangsi/app_file"
REMOTE_OUTPUT_DIR = "/bassgpfs2/data_reverse/wangsi"

sftp_config = {
    "HOSTNAME": "134.80.199.252",
    "USERNAME": "wangsi",
    "PORT": 22,
    "PASSWORD": "W_s173O"
}

mysql_config = {
    "host": "134.84.22.223",
    "user": "root",
    "port": 16308,
    "password": "RejRea@666",
    "db": "reject_reason",
    "charset": "utf8mb4"
}


# MODEL_NAME = "ROOT-JIUTIAN-75B-8k-chat"
# BASE_URL = "http://134.84.60.31:20005/v1/chat/completions"
# MODEL_KEY = "sk-m-0c1af759ad3f4eca8585d7a69eb573ce"

MODEL_NAME = "BIGDATA-YX-JT-75B"
BASE_URL = "http://134.84.255.13:23471/v1/chat/completions"
MODEL_KEY = "sk-Vvi0AzEwDItljBn9Yu8e0g"

# BASE_URL = "http://134.84.255.13:23471/v1/chat/completions"
# MODEL_NAME = "Qwen2_5_32B_Instruct"
# MODEL_KEY = "sk--eAzNvn_n7UrCvUZPIn5IA"

# 服务启动命令
# docker run -d -it --net=host --name=86_reject_reason -e TZ=Asia/Shanghai
# -v /app/yangyu/86_reject_reason:/home/86_reject_reason aicrm:v2 python /home/86_reject_reason/main.py

# docker run -d --name mysql-yy -e MYSQL_ROOT_PASSWORD=123456 -e TZ=Aisa/Shanghai -p 16308:3306
# -v /app/yangyu/data/mysql/conf:/etc/mysql/conf.d -v /app/yangyu/data/mysql/data:/var/lib/mysql
# -v /app/yangyu/data/mysql/logs:/var/log/mysql mysql:8.0
