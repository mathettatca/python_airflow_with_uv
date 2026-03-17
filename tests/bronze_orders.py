import os
import logging
import pprint
from datetime import datetime
from airflow.models import DagBag

# --- CẤU HÌNH LOGGING ---
BASE_LOG_DIR = os.path.join(os.getcwd(), 'tests/logs/dags')
file_name = os.path.basename(__file__).split('.')[0]
date_str = datetime.now().strftime('%Y_%m_%d')
log_dir = os.path.join(BASE_LOG_DIR, f'{file_name}', f'{date_str}')
os.makedirs(log_dir, exist_ok=True)
log_file_path = os.path.join(log_dir, f'{file_name}.log')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file_path),
        logging.StreamHandler()
    ],
    force=True
)

# Khởi tạo logger cho module này
logger = logging.getLogger(__name__)

# --- CÁC HÀM TEST ---

def test_dagbag_no_import_errors():
    logger.info("Bắt đầu kiểm tra Import Errors trong DagBag...")
    dagbag = DagBag(dag_folder="dags/", include_examples=False)
    
    if dagbag.import_errors:
        logger.error(f"Phát hiện lỗi Import: {dagbag.import_errors}")
    else:
        logger.info("Không có lỗi Import nào.")

    assert dagbag.import_errors == {}, f"Các file bị lỗi: {dagbag.import_errors}"

def test_bronze_orders_exists():
    dag_id = "bronze_orders"
    logger.info(f"Kiểm tra sự tồn tại của DAG: {dag_id}")
    
    dagbag = DagBag(dag_folder="dags/", include_examples=False)
    
    exists = dag_id in dagbag.dags
    if exists:
        logger.info(f"DAG '{dag_id}' tồn tại.")
    else:
        logger.error(f"DAG '{dag_id}' KHÔNG tìm thấy trong thư mục dags/")

    assert exists, f"DAG {dag_id} không tìm thấy!"

def test_bronze_orders_has_correct_tasks():
    dag_id = "bronze_orders"
    expected_tasks = ["validate_source", "extract", "ingest_raw", "log_completion"]
    
    logger.info(f"Kiểm tra danh sách tasks của DAG: {dag_id}")
    
    dagbag = DagBag(dag_folder="dags/", include_examples=False)
    dag = dagbag.get_dag(dag_id)
    
    task_ids = [task.task_id for task in dag.tasks]
    logger.info(f"Tasks hiện có trong DAG: {task_ids}")

    for task in expected_tasks:
        if task in task_ids:
            logger.info(f"Task '{task}': OK")
        else:
            logger.error(f"Task '{task}': MISSING")
        assert task in task_ids