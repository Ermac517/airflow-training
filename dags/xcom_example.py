"""
XCom Example DAG
----------------
Task A sends (pushes) a value
Task B receives (pulls) the value
"""

from airflow import DAG
from airflow.decorators import task
from datetime import datetime

default_args = {"owner": "airflow"}

with DAG(
    dag_id="xcom_example",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    description="Demo DAG showing XCom push/pull"
):

    @task
    def task_a_generate_count():
        count = 50  # pretend we processed 50 rows
        return count   # XCom PUSH

    @task
    def task_b_print_count(count_received):
        print(f"Task B received count from XCom: {count_received}")

    count = task_a_generate_count()
    task_b_print_count(count)
