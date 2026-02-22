"""
Backfill & Catchup Example DAG
------------------------------
This DAG runs daily. Airflow can backfill past dates.
"""

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from datetime import datetime

default_args = {"owner": "airflow"}

with DAG(
    dag_id="backfill_example",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=True,   # IMPORTANT
    description="Shows how Airflow generates missed runs"
):
    EmptyOperator(task_id="run_daily_task")
