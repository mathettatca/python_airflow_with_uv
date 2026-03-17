import os

# Quy định tên môi trường bằng biến môi trường (mặc định là 'dev')
ENVIRONMENT = os.getenv("APP_ENV", "dev")
## get cwd 
CWD = os.getcwd()

CONFIG = {
    "dev": {
        "DATA_PATH": "data/mock/orders.json",
        "DEBUG": True,
    },
    "production": {
        "DATA_PATH": "/opt/airflow/data_prod",
        "DEBUG": False,
    }
}

# Lấy cấu hình của môi trường hiện tại (nếu người dùng truyền sai thì fallback về dev)
current_config = CONFIG.get(ENVIRONMENT, CONFIG["dev"])

# Khai báo các variable để file khác có thể import (như trước đây)
# DATA_PATH sẽ tự động join với CWD, đối với đường dẫn tuyệt đối (production) os.path.join sẽ giữ nguyên
DATA_PATH = os.path.join(CWD, current_config["DATA_PATH"])
DEBUG = current_config["DEBUG"]
