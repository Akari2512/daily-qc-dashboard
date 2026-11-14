import json
import os
import subprocess
import pytest


def test_dags_load_in_container():
    """Verify both DAGs load successfully in Airflow environment without import errors"""
    cmd = [
        "docker", "exec", "airflow-dag-processor",
        "python", "-c",
        """
from airflow.dag_processing.dagbag import DagBag
db = DagBag(dag_folder='/opt/airflow/dags')
assert 'dag_qc_data_fetch' in db.dags, "Missing dag_qc_data_fetch"
assert 'dag_qc_data_fetch_custom' in db.dags, "Missing dag_qc_data_fetch_custom"
assert len(db.import_errors) == 0, f"DAG import errors: {db.import_errors}"
print("DAGs verified successfully")
"""
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0, f"Error loading DAGs: {res.stderr}"
    assert "DAGs verified successfully" in res.stdout


def test_custom_dag_concurrency_and_pool():
    """Verify max_active_runs and pool configuration for custom on-demand DAG"""
    cmd = [
        "docker", "exec", "airflow-dag-processor",
        "python", "-c",
        """
from airflow.dag_processing.dagbag import DagBag
from airflow.task.trigger_rule import TriggerRule

db = DagBag(dag_folder='/opt/airflow/dags')
custom_dag = db.dags['dag_qc_data_fetch_custom']

assert custom_dag.max_active_runs == 10, f"max_active_runs must be 10, got {custom_dag.max_active_runs}"
assert custom_dag.max_active_tasks == 8, f"max_active_tasks must be 8, got {custom_dag.max_active_tasks}"

# Check consolidate task
consolidate_task = custom_dag.get_task("consolidate_snapshots")
assert consolidate_task.pool == "duckdb_consolidate_pool", f"Pool must be duckdb_consolidate_pool, got {consolidate_task.pool}"
assert consolidate_task.trigger_rule == TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS

# Check fetch_client tasks have skip_on_exit_code = [99]
for t in custom_dag.tasks:
    if t.task_id.startswith("fetch_client_"):
        assert 99 in (t.skip_on_exit_code or []), f"Task {t.task_id} missing skip_on_exit_code=99"

print("Custom DAG specs verified successfully")
"""
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0, f"Error checking Custom DAG: {res.stderr}"
    assert "Custom DAG specs verified successfully" in res.stdout


def test_full_client_dag_specs():
    """Verify configuration for full client scheduled DAG"""
    cmd = [
        "docker", "exec", "airflow-dag-processor",
        "python", "-c",
        """
from airflow.dag_processing.dagbag import DagBag
from airflow.task.trigger_rule import TriggerRule

db = DagBag(dag_folder='/opt/airflow/dags')
full_dag = db.dags['dag_qc_data_fetch']

consolidate_task = full_dag.get_task("consolidate_snapshots")
assert consolidate_task.pool == "duckdb_consolidate_pool"
assert consolidate_task.trigger_rule == TriggerRule.ALL_DONE

# Check timetable
tt = full_dag.timetable
assert "45 3 * * *" in tt.crons
assert "30 7 * * *" in tt.crons

print("Full client DAG specs verified successfully")
"""
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0, f"Error checking Full DAG: {res.stderr}"
    assert "Full client DAG specs verified successfully" in res.stdout


def test_duckdb_consolidate_pool_exists():
    """Verify Airflow Pool duckdb_consolidate_pool exists with slot=1"""
    cmd = [
        "docker", "exec", "airflow-scheduler",
        "python", "-c",
        """
from airflow.models.pool import Pool
from airflow.utils.session import create_session

with create_session() as session:
    pool = session.query(Pool).filter(Pool.pool == 'duckdb_consolidate_pool').first()
    assert pool is not None, "Pool duckdb_consolidate_pool has not been created"
    assert pool.slots == 1, f"Slots must be 1, got {pool.slots}"
    print("Pool verified successfully")
"""
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0, f"Error checking Pool: {res.stderr}"
    assert "Pool verified successfully" in res.stdout
