import json
import os
import re
from datetime import datetime, timedelta
from airflow import DAG
from airflow.models.param import Param
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.task.trigger_rule import TriggerRule

try:
    from airflow.sdk import TaskGroup
except ImportError:
    from airflow.utils.task_group import TaskGroup

AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
CLIENTS_FILE = os.path.join(AIRFLOW_HOME, "clients.json")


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
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="dag_qc_data_fetch_custom",
    default_args=default_args,
    description="Custom on-demand pipeline (manual trigger) for one or multiple selected clients",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=10,
    max_active_tasks=8,
    tags=["qc", "custom-trigger", "on-demand", "postgresql", "duckdb"],
    params={
        "selected_clients": Param(
            default=[],
            type="array",
            description="List of client names to process (e.g., ['abbott', 'shiseido']).",
        )
    },
) as dag:

    start_task = EmptyOperator(task_id="start_custom_pipeline")

    companies = get_client_companies()

    with TaskGroup(
        group_id="fetch",
        prefix_group_id=False,
        tooltip="Fetch QC data for selected clients",
    ) as fetch_group:
        if companies:
            for company in companies:
                safe_id = sanitize_task_id(company)

                # Using BashOperator with skip_on_exit_code=99:
                # 1. Real-time log streaming per line just like the scheduled full DAG.
                # 2. If client is not in selected_clients -> exit 99 -> Airflow marks task state as SKIPPED.
                # 3. If client is in selected_clients -> runs fetch_data.py --client '{company}' and streams logs directly.
                bash_command_template = f"""
{{% set conf = (dag_run.conf if (dag_run and dag_run.conf) else {{}}) %}}
{{% set selected = conf.get("selected_clients", []) %}}
{{% if not selected %}}
echo "⚠️ No clients selected in configuration. Skipping task."
exit 99
{{% endif %}}
target="{company}"
selected_list=({{% for c in selected %}}"{{{{ c }}}}" {{% endfor %}})
found=0
for c in "${{selected_list[@]}}"; do
    if [ "${{c,,}}" = "${{target,,}}" ]; then
        found=1
        break
    fi
done
if [ $found -eq 0 ]; then
    echo "⏭️ Client $target is not selected in this run. Skipping task."
    exit 99
fi
cd {AIRFLOW_HOME} && python fetch_data.py --client "$target"
"""

                BashOperator(
                    task_id=f"fetch_client_{safe_id}",
                    bash_command=bash_command_template,
                    skip_on_exit_code=99,
                    execution_timeout=timedelta(minutes=10),
                )
        else:
            EmptyOperator(task_id="no_clients_configured")

    # NONE_FAILED_MIN_ONE_SUCCESS:
    # - If all selected clients SUCCEED and unselected clients are SKIPPED -> consolidate runs -> DAG SUCCEEDS.
    # - If any selected client FAILS -> consolidate does NOT run -> DAG FAILS.
    # pool="duckdb_consolidate_pool" (1 slot) ensures safe serialized DuckDB writes under concurrent executions.
    consolidate_task = BashOperator(
        task_id="consolidate_snapshots",
        bash_command=f"cd {AIRFLOW_HOME} && python fetch_data.py --consolidate",
        pool="duckdb_consolidate_pool",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        execution_timeout=timedelta(minutes=5),
    )

    start_task >> fetch_group >> consolidate_task
