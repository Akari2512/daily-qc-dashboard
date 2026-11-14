import json
import os
import re
import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.task.trigger_rule import TriggerRule

try:
    from airflow.sdk import TaskGroup
except ImportError:
    from airflow.utils.task_group import TaskGroup

AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
CLIENTS_FILE = os.path.join(AIRFLOW_HOME, "clients.json")
PLUGINS_DIR = os.path.join(AIRFLOW_HOME, "plugins")

if PLUGINS_DIR not in sys.path:
    sys.path.append(PLUGINS_DIR)

try:
    from multi_cron_timetable import MultiCronTriggerTimetable
    # 10:45 VN (03:45 UTC) and 14:30 VN (07:30 UTC) daily
    dag_schedule = MultiCronTriggerTimetable(["45 3 * * *", "30 7 * * *"], timezone="UTC")
except Exception as e:
    print(f"⚠️ MultiCronTriggerTimetable fallback due to: {e}")
    dag_schedule = "45 3 * * *"


def get_client_companies():
    """Read list of clients from clients.json file."""
    if not os.path.exists(CLIENTS_FILE):
        return []
    try:
        with open(CLIENTS_FILE, "r", encoding="utf-8") as f:
            clients_data = json.load(f)
            return [c["company_name"] for c in clients_data if "company_name" in c]
    except Exception as e:
        print(f"⚠️ Error reading file {CLIENTS_FILE}: {e}")
        return []


def sanitize_task_id(name: str) -> str:
    """Remove special characters to create a valid Airflow task_id."""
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
    description="Automated pipeline to extract QC metrics for all clients at 10:45 and 14:30 daily (03:45 and 07:30 UTC)",
    schedule=dag_schedule,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    tags=["qc", "daily-qc", "full-client", "postgresql", "duckdb"],
) as dag:

    start_task = EmptyOperator(task_id="start_pipeline")

    companies = get_client_companies()

    with TaskGroup(
        group_id="fetch",
        prefix_group_id=False,
        tooltip="Fetch QC data for all clients",
    ) as fetch_group:
        if companies:
            for company in companies:
                safe_id = sanitize_task_id(company)
                BashOperator(
                    task_id=f"fetch_client_{safe_id}",
                    bash_command=(
                        f"cd {AIRFLOW_HOME} && "
                        f"python fetch_data.py --client '{company}'"
                    ),
                    execution_timeout=timedelta(minutes=10),
                )
        else:
            EmptyOperator(task_id="no_clients_configured")

    consolidate_task = BashOperator(
        task_id="consolidate_snapshots",
        bash_command=f"cd {AIRFLOW_HOME} && python fetch_data.py --consolidate",
        pool="duckdb_consolidate_pool",
        trigger_rule=TriggerRule.ALL_DONE,
        execution_timeout=timedelta(minutes=5),
    )

    start_task >> fetch_group >> consolidate_task
