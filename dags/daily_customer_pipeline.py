"""
Daily Backfill Pipeline
-----------------------
Runs daily ETL with execution_date.
Used for backfill and date-based processing.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import psycopg2

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(seconds=10)
}

def load_daily_data(execution_date, **kwargs):

    # Convert Airflow execution date to string
    run_date = execution_date.strftime("%Y-%m-%d")
    print(f"Running daily ETL for date: {run_date}")

    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow"
    )

    # For demo: Filter customers by date (simulate)
    df = pd.read_sql("SELECT * FROM gold_customers", conn)
    df["dt"] = run_date

    # Write partitioned table:
    table_name = f"gold_customers_{run_date.replace('-', '_')}"
    df.to_sql(table_name, conn, if_exists="replace", index=False)

    print(f"Loaded partition: {table_name}")

with DAG(
    dag_id="daily_customer_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",    # runs every day
    catchup=True,                  # THIS ENABLES BACKFILL
    default_args=default_args,
    description="Daily ETL pipeline for backfill"
) as dag:

    PythonOperator(
        task_id="load_daily_data",
        python_callable=load_daily_data,
        provide_context=True
    )
