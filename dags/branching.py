from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from datetime import datetime
import os

def choose_path():
    file_path = "/opt/airflow/dags/files/customers.csv"
    size = os.path.getsize(file_path)
    
    if size > 100_000:
        return "use_spark"
    else:
        return "use_pandas"

with DAG(
    "branching_example",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False
):

    branch = BranchPythonOperator(
        task_id="branch_task",
        python_callable=choose_path
    )

    use_pandas = EmptyOperator(task_id="use_pandas")
    use_spark = EmptyOperator(task_id="use_spark")

    branch >> [use_pandas, use_spark]