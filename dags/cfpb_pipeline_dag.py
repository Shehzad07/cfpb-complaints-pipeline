from pathlib import Path
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = str(Path(__file__).resolve().parents[1])
PYTHON = f"{PROJECT_DIR}/.venv/bin/python"

with DAG(
    dag_id="cfpb_medallion_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }, 
) as dag:
    ingest = BashOperator(
        task_id="ingest",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON} scripts/cfpb_ingest.py",
    )

    silver = BashOperator(
        task_id="silver",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON} scripts/silver.py",
    )

    gold = BashOperator(
        task_id="gold",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON} scripts/gold.py",
    )

    ingest >> silver >> gold