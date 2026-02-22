from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

def hello():
    print("Hello from Airflow Docker!")

with DAG(
    dag_id="sample_dag",
    start_date=datetime(2023, 1, 1),
    schedule_interval="@daily",
    catchup=False,
):
    task1 = PythonOperator(
        task_id="hello_task",
        python_callable=hello
    )