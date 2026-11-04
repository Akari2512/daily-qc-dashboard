import json
import os
import re
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.task.trigger_rule import TriggerRule

AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
CLIENTS_FILE = os.path.join(AIRFLOW_HOME, "clients.json")


def get_client_companies():
    """Đọc danh sách các client từ file clients.json"""
    if not os.path.exists(CLIENTS_FILE):
        return []
    try:
        with open(CLIENTS_FILE, "r", encoding="utf-8") as f:
            clients_data = json.load(f)
            return [c["company_name"] for c in clients_data if "company_name" in c]
    except Exception as e:
        print(f"⚠️ Lỗi khi đọc file {CLIENTS_FILE}: {e}")
        return []


def sanitize_task_id(name: str) -> str:
    """Loại bỏ ký tự đặc biệt để tạo task_id hợp lệ trong Airflow"""
    return re.sub(r"[^a-zA-Z0-9_\-\.]", "_", name)


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="dag_qc_data_fetch",
    default_args=default_args,
    description="Pipeline tự động trích xuất QC metrics và cập nhật DuckDB snapshot",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    tags=["qc", "daily-qc", "postgresql", "duckdb"],
) as dag:

    start_task = EmptyOperator(task_id="start_pipeline")

    companies = get_client_companies()
    fetch_tasks = []

    for company in companies:
        safe_id = sanitize_task_id(company)
        task = BashOperator(
            task_id=f"fetch_client_{safe_id}",
            bash_command=(
                f"cd {AIRFLOW_HOME} && "
                f"python fetch_data.py --client '{company}'"
            ),
            execution_timeout=timedelta(minutes=10),
        )
        start_task >> task
        fetch_tasks.append(task)

    consolidate_task = BashOperator(
        task_id="consolidate_snapshots",
        bash_command=f"cd {AIRFLOW_HOME} && python fetch_data.py --consolidate",
        trigger_rule=TriggerRule.ALL_DONE,
        execution_timeout=timedelta(minutes=5),
    )

    if fetch_tasks:
        for t in fetch_tasks:
            t >> consolidate_task
    else:
        no_clients_task = EmptyOperator(task_id="no_clients_configured")
        start_task >> no_clients_task >> consolidate_task
