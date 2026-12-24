from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_PROJECT_DIR = "/media/ramvic/New Volume/DE/Proj/Hiring_platform_proj/dbt_hiring_plat"
VENV_PATH = "/media/ramvic/New Volume/DE/Proj/Hiring_platform_proj/.venv/bin/activate"

default_args = {
    "owner": "ramvic",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="hiring_platform_dbt_pipeline",
    default_args=default_args,
    description="End-to-end dbt transformation, testing, and snapshot pipeline",
    schedule_interval=None,  
    start_date=datetime(2026, 10, 1),
    catchup=False,
    tags=["dbt", "elt", "hiring_platform"],
) as dag:

    dbt_base_cmd = f"source '{VENV_PATH}' && cd '{DBT_PROJECT_DIR}' && "

    dbt_seed_task = BashOperator(
        task_id="dbt_seed",
        bash_command=f"{dbt_base_cmd} dbt seed",
    )

    dbt_run_task = BashOperator(
        task_id="dbt_run",
        bash_command=f"{dbt_base_cmd} dbt run",
    )

    dbt_test_task = BashOperator(
        task_id="dbt_test",
        bash_command=f"{dbt_base_cmd} dbt test",
    )

    dbt_snapshot_task = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"{dbt_base_cmd} dbt snapshot",
    )

    dbt_seed_task >> dbt_run_task >> dbt_test_task >> dbt_snapshot_task
