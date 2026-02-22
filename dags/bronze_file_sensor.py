"""
FILE SENSOR DAG (AUTO INGESTION)
--------------------------------
This DAG watches a folder for a file (customers.csv).
As soon as the file arrives, this DAG automatically
triggers the Bronze ingestion DAG.

CONCEPTS COVERED:
✔ FileSensor
✔ fs_default connection
✔ poke_interval
✔ timeout
✔ mode = poke vs reschedule
✔ TriggerDagRunOperator
"""

from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta

# Default DAG arguments
default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(seconds=20)
}

# File path inside Docker container
# VERY IMPORTANT → Sensors always use container path, NOT local path
FILE_TO_WATCH = "/opt/airflow/dags/files/customers.csv"

with DAG(
    dag_id="sensor_watch_customer_file",
    default_args=default_args,
    schedule_interval=None,    # run only once unless manually triggered
    catchup=False,
    description="Watches for customers.csv → triggers Bronze pipeline"
) as dag:

    # ---------------------------------------------------
    # WAIT FOR CUSTOMERS CSV FILE
    # ---------------------------------------------------
    wait_for_file = FileSensor(
        task_id="wait_for_customers_file",

        # Path of CSV inside the container
        filepath=FILE_TO_WATCH,

        # Airflow built-in filesystem connection
        fs_conn_id="fs_default",

        # Check every 10 seconds
        poke_interval=10,

        # If file doesn’t appear within 10 minutes → fail
        timeout=60 * 10,

        # "poke" = keeps task running
        # "reschedule" = frees worker slot (used in production)
        mode="poke"
    )

    # ---------------------------------------------------
    # TRIGGER BRONZE PIPELINE WHEN FILE EXISTS
    # ---------------------------------------------------
    trigger_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze_dag",
        trigger_dag_id="bronze_load_customers",
        reset_dag_run=True,   # important → starts a FRESH bronze run
    )

    # DAG Flow
    wait_for_file >> trigger_bronze
