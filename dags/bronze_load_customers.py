"""
BRONZE LAYER DAG
----------------
This DAG loads raw CSV data into PostgreSQL (Bronze Layer).
It performs **no transformations**—Bronze = raw landing zone.
Students must understand: Bronze = RAW data exactly as received.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
from datetime import datetime

# Default DAG metadata (applies to all tasks)
default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1)
}

# File path inside Docker container
# Very important: ALWAYS check container path, not local path
FILE_PATH = "/opt/airflow/dags/files/customers.csv"

def load_bronze_customers():
    """
    Step 1: Read CSV file
    Step 2: Connect to PostgreSQL using Airflow Connection
    Step 3: Create bronze table if not exists
    Step 4: Truncate table (optional, but useful for demo)
    Step 5: Insert CSV data into Bronze table
    """

    # Load CSV → Pandas DataFrame
    df = pd.read_csv(FILE_PATH)

    # Create connection using Airflow's postgres_data conn_id
    hook = PostgresHook(postgres_conn_id="postgres_data")
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Bronze table — RAW schema
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS bronze_customers (
        customer_id INT,
        first_name VARCHAR(50),
        last_name VARCHAR(50),
        email VARCHAR(255),
        phone VARCHAR(30),
        age INT,
        gender VARCHAR(20),
        city VARCHAR(100),
        state VARCHAR(100),
        country VARCHAR(100),
        sign_up_date DATE,
        status VARCHAR(20),
        segment VARCHAR(20)
    );
    """)

    # Clean start for demo — in real world we append
    cursor.execute("TRUNCATE TABLE bronze_customers;")

    # Insert CSV rows 1 by 1
    insert_sql = """
        INSERT INTO bronze_customers (
          customer_id, first_name, last_name, email, phone, age, gender,
          city, state, country, sign_up_date, status, segment
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """

    for _, row in df.iterrows():
        cursor.execute(insert_sql, tuple(row))

    conn.commit()
    cursor.close()
    conn.close()

    print(f"Bronze load completed: {len(df)} rows inserted.")

# DAG DEFINITION
with DAG(
    dag_id="bronze_load_customers",
    default_args=default_args,
    schedule_interval=None,  # Manual run only
    catchup=False,
    description="Load CSV into Bronze Layer (RAW data)"
) as dag:

    load_bronze = PythonOperator(
        task_id="load_bronze_customers",
        python_callable=load_bronze_customers
    )

    load_bronze
