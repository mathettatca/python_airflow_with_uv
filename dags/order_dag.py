from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from pendulum import datetime, now
from datetime import timedelta
import os
import json
import logging
from shared.configs.constants import DATA_PATH, CWD

REQUIRED_FIELDS = ["order_id", "user_id", "amount", "status"]

# ── DAG ─────────────────────────────────────────
@dag(
    dag_id="bronze_orders",
    start_date=datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data_engineer",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
    }
)
def bronze_orders():

    validate_source = BashOperator(
        task_id="validate_source",
        bash_command=f"test -f {DATA_PATH} && test -s {DATA_PATH}"
    )

    @task(task_id="extract")
    def extract():
        if not os.path.exists(DATA_PATH):
            raise FileNotFoundError(f"File không tồn tại: {DATA_PATH}")

        with open(DATA_PATH, "r") as f:
            data = json.load(f)

        if not data:
            raise ValueError("File rỗng — không có records")

        return data

    @task(task_id="ingest_raw")
    def ingest_raw(data):
        valid, invalid = [], []

        for record in data:
            missing = [f for f in REQUIRED_FIELDS if f not in record]
            if missing:
                logging.warning(f"Record thiếu fields {missing}: {record}")
                invalid.append(record)
            else:
                valid.append(record)

        stats = {
            "total_records"  : len(data),
            "valid_records"  : len(valid),
            "invalid_records": len(invalid),
            "file_path"      : DATA_PATH,
        }
        logging.info(f"Ingest stats: {stats}")
        return stats

    @task(task_id="log_completion")
    def log_completion(stats):
        report = f"""
============================================
BRONZE LAYER COMPLETE
============================================
File         : {stats['file_path']}
Total records: {stats['total_records']}
Valid        : {stats['valid_records']}
Invalid      : {stats['invalid_records']}
Completed at : {now('UTC').isoformat()}
============================================"""
        logging.info(report)

    # ── Dependencies ────────────────────────────
    raw_data  = extract()
    stats     = ingest_raw(raw_data)
    
    validate_source >> raw_data
    log_completion(stats)

bronze_orders()