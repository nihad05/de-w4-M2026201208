import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.config import STUDENT_ID
from src.extract import extract_day
from src.load import load_day
from src.transform import transform_day


def extract_task(day: str) -> str:
    return str(extract_day(day))


def transform_task(day: str) -> str:
    return str(transform_day(day))


def load_task(day: str) -> int:
    return load_day(day)


with DAG(
    dag_id=f"week4_{STUDENT_ID}",
    description="Unreliable mock API -> bronze JSON -> silver/gold Parquet -> SQLite upsert",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": STUDENT_ID,
        "retries": 3,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=2),
    },
    tags=["week4", "de"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=extract_task, op_kwargs={"day": "{{ ds }}"})
    transform = PythonOperator(task_id="transform", python_callable=transform_task, op_kwargs={"day": "{{ ds }}"})
    load = PythonOperator(task_id="load", python_callable=load_task, op_kwargs={"day": "{{ ds }}"})

    extract >> transform >> load
