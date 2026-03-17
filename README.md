*Đúc kết từ toàn bộ buổi thực hành*

## PHASE 1 — Chuẩn bị môi trường

```bash
# Bước 1: Kiểm tra Python version
python --version   # Cần 3.10, 3.11, 3.12, hoặc 3.13

# Bước 2: Tạo project với uv
uv init my_airflow_project
cd my_airflow_project

# Bước 3: Cài Airflow với constraint file
uv add apache-airflow
```

> ⚠️ **Bài học thực tế:** Phải dùng constraint file để tránh dependency hell — các packages phải tương thích với nhau hoàn toàn.
> 

---

## PHASE 2 — Cấu hình AIRFLOW_HOME

```bash
# Bước 4: Set AIRFLOW_HOME
export AIRFLOW_HOME=~/airflow_project

# Bước 5: Persist vào ~/.zshrc (QUAN TRỌNG!)
echo 'export AIRFLOW_HOME=~/airflow_project' >> ~/.zshrc
source ~/.zshrc

# Bước 6: Verify
echo $AIRFLOW_HOME
# → /Users/yourname/airflow_project
```

> ⚠️ **Bài học thực tế:** Nếu không persist → mỗi terminal session có AIRFLOW_HOME khác nhau → query sai database → bugs khó hiểu.
> 

---

## PHASE 3 — Khởi tạo Database

```bash
# Bước 7: Tạo cấu trúc thư mục
mkdir -p $AIRFLOW_HOME/dags
mkdir -p $AIRFLOW_HOME/logs
mkdir -p $AIRFLOW_HOME/plugins

# Bước 8: Migrate database
uv run airflow db migrate

# Bước 9: Verify DB được tạo
ls -la $AIRFLOW_HOME/
# → airflow.cfg, airflow.db, logs/
```

---

## PHASE 4 — Cấu hình `airflow.cfg`

```bash
# Bước 10: Mở và chỉnh sửa config
nano $AIRFLOW_HOME/airflow.cfg
```

Các settings **bắt buộc** phải chỉnh:

```
[core]
dags_folder = /path/to/your/dags
load_examples = False                  # Tắt DAG mẫu
dags_are_paused_at_creation = False    # Tránh queued mãi mãi

[database]
sql_alchemy_conn = sqlite:////path/to/airflow.db
# Production: đổi sang PostgreSQL

[scheduler]
scheduler_heartbeat_sec = 5
```

> ⚠️ **Bài học thực tế:** `dags_are_paused_at_creation = True` là default → DAG mới luôn bị paused → runs mãi ở queued.
> 

---

## PHASE 5 — Tạo Admin User

```bash
# Bước 11: Tạo user
uv run airflow users create \
    --username admin \
    --firstname Your \
    --lastname Name \
    --role Admin \
    --email admin@example.com \
    --password admin
```

> ⚠️ **Bài học thực tế:** Airflow không có default credentials — Security by Design. Password được hash bằng bcrypt trong Metadata DB.
> 

---

## PHASE 6 — Cấu trúc Project

```
my_airflow_project/
    ├── dags/
    │     ├── orders/
    │     │     ├── bronze_orders.py
    │     │     ├── silver_orders.py
    │     │     └── gold_orders.py
    │     ├── products/
    │     └── users/
    ├── tests/
    │     ├── unit/
    │     │     └── test_dag_integrity.py
    │     └── integration/
    │           ├── tc1_retry.py
    │           ├── tc2_timeout.py
    │           └── tc3_upstream_fail.py
    ├── data/
    │     └── mock/
    │           └── orders.json
    ├── plugins/
    └── pyproject.toml
```

> ⚠️ **Bài học thực tế:** KHÔNG đặt test files trong `dags/` — Scheduler sẽ load chúng như DAG thật.
> 

---

## PHASE 7 — Viết DAG đầu tiên

```python
# dags/orders/bronze_orders.py
from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator
from pendulum import datetime
from datetime import timedelta
import json, os, logging

@dag(
    dag_id="bronze_orders",
    start_date=datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,   # ← Tránh queued mãi
    default_args={
        "owner": "data_engineer",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
    }
)
def bronze_orders():

    validate_source = BashOperator(
        task_id="validate_source",
        bash_command="test -f data/mock/orders.json && test -s data/mock/orders.json",
    )

    @task(task_id="extract")
    def extract():
        if not os.path.exists("data/mock/orders.json"):
            raise FileNotFoundError("File không tồn tại")
        with open("data/mock/orders.json") as f:
            data = json.load(f)
        if not data:
            raise ValueError("File rỗng")
        return data

    @task(task_id="ingest_raw")
    def ingest_raw(data):
        REQUIRED = ["order_id", "user_id", "amount", "status"]
        valid = [r for r in data if all(f in r for f in REQUIRED)]
        invalid = [r for r in data if not all(f in r for f in REQUIRED)]
        stats = {
            "total_records"  : len(data),
            "valid_records"  : len(valid),
            "invalid_records": len(invalid),
        }
        logging.info(f"Stats: {stats}")
        return stats

    @task(task_id="log_completion")
    def log_completion(stats):
        logging.info(f"""
============================================
BRONZE LAYER COMPLETE
Total  : {stats['total_records']}
Valid  : {stats['valid_records']}
Invalid: {stats['invalid_records']}
============================================""")

    raw_data = extract()
    stats    = ingest_raw(raw_data)
    log_completion(stats)
    validate_source >> raw_data

bronze_orders()
```

---

## PHASE 8 — Test trước khi chạy

```bash
# Bước 12: DagBag test (không cần Airflow running)
uv run pytest tests/unit/test_dag_integrity.py -v

# Bước 13: Test từng task riêng lẻ
uv run airflow tasks test bronze_orders validate_source 2026-01-01
uv run airflow tasks test bronze_orders extract 2026-01-01
```

---

## PHASE 9 — Khởi động và Chạy

```bash
# Bước 14: Start Airflow (PHẢI chạy TRƯỚC khi trigger)
uv run airflow standalone

# Bước 15: Verify DAG không bị paused
uv run airflow dags details bronze_orders | grep is_paused
# → is_paused | False  ✅

# Bước 16: Unpause nếu cần
uv run airflow dags unpause bronze_orders

# Bước 17: Trigger DAG
uv run airflow dags trigger bronze_orders

# Bước 18: Theo dõi
uv run airflow dags list-runs -d bronze_orders
```

---

## PHASE 10 — Verify thành công

```bash
# Bước 19: Kiểm tra state
uv run airflow dags list-runs -d bronze_orders
# → state = success ✅

# Bước 20: Xem log từng task
uv run airflow tasks logs bronze_orders log_completion <run_id>

# Bước 21: Kiểm tra DB trực tiếp
sqlite3 $AIRFLOW_HOME/airflow.db \
    "SELECT dag_id, run_id, state FROM dag_run \
     WHERE dag_id = 'bronze_orders'"
```

---

## ⚠️ CHECKLIST — Những lỗi hay gặp

```
□ AIRFLOW_HOME chưa persist vào ~/.zshrc
  → Fix: echo 'export AIRFLOW_HOME=...' >> ~/.zshrc

□ DAG bị paused mặc định
  → Fix: is_paused_upon_creation=False trong @dag
         hoặc airflow dags unpause <dag_id>

□ Trigger DAG trước khi start Airflow
  → Fix: Luôn start airflow standalone TRƯỚC

□ SQLite khi query trực tiếp
  → Fix: airflow config get-value database sql_alchemy_conn
         để biết đúng file DB

□ load_examples = True
  → Fix: Tắt trong airflow.cfg

□ Test files trong dags/ folder
  → Fix: Chuyển sang tests/ ở root level

□ catchup = True với start_date cũ
  → Fix: catchup=False hoặc thêm max_active_runs
```

## 🗺️ Bức tranh tổng quan

```
pyproject.toml (uv)
      ↓
AIRFLOW_HOME  →  airflow.cfg  →  cấu hình toàn bộ
                 airflow.db   →  Metadata (state, runs, users)
                 dags/        →  Business logic
                 logs/        →  Debug
      ↓
airflow standalone
  ├── Scheduler   → polling DB, tạo DAG Runs
  ├── API Server  → serve Web UI port 8080
  ├── DAG Processor → scan dags/, parse files
  └── Triggerer   → async polling cho Deferrable Operators
      ↓
DAG trigger → queued → running → success
```

---

> 🎯 **Câu hỏi phỏng vấn mày phải trả lời được:***"Walk me through how you would set up Airflow from scratch for a production ecommerce data platform."*
> 
> 
> Dựa vào 10 phases trên — mày đã có thể trả lời câu này một cách tự tin! 🏆
>