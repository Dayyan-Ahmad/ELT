from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="extract_load_dag",
    schedule=None,
    start_date=datetime(2026,12,21),
    catchup=False,
    default_args={
        "retries": 2
    }
) as dag:

    run_extract_load = BashOperator(
        task_id="run_extract_load",
        bash_command="cd /Users/dayyanahmad/ELT && .venv/bin/python main.py"
    )