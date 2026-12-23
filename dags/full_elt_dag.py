from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="full_elt_dag",
    schedule=None,
    start_date=datetime(2026,12,21),
    catchup=False,
    default_args={
        "retries":2
    }
) as dag:
    
    run_extract_load = BashOperator(
        task_id="run_extract_load",
        bash_command="cd /Users/dayyanahmad/ELT && .venv/bin/python main.py"
    )

    run_staging_transformation= BashOperator(
        task_id="run_staging_transformation",
        bash_command="cd /Users/dayyanahmad/ELT/elt && /Users/dayyanahmad/ELT/.venv/bin/dbt run --select staging"
    )

    run_products_snapshot= BashOperator(
        task_id="run_products_snapshot",
        bash_command="cd /Users/dayyanahmad/ELT/elt && /Users/dayyanahmad/ELT/.venv/bin/dbt snapshot"
    )

    run_marts_transformation= BashOperator(
        task_id="run_marts_transformation",
        bash_command="cd /Users/dayyanahmad/ELT/elt && /Users/dayyanahmad/ELT/.venv/bin/dbt run --select marts"
    )

    run_tests = BashOperator(
        task_id="run_tests",
        bash_command="cd /Users/dayyanahmad/ELT/elt && /Users/dayyanahmad/ELT/.venv/bin/dbt test"
    )

    run_extract_load >> run_staging_transformation >> run_products_snapshot >> run_marts_transformation >> run_tests