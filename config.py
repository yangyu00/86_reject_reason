import os

UPDATE_HOUR = 19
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


MODEL_NAME = "BIGDATA-YX-JT-75B"
BASE_URL = "http://134.84.255.13:23471/v1/chat/completions"
MODEL_KEY = "sk-Vvi0AzEwDItljBn9Yu8e0g"


