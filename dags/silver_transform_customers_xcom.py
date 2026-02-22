"""
Silver Layer with Metadata (XCom)
---------------------------------
This Silver layer cleans the data AND returns metadata
that Gold layer will use.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import psycopg2

def transform_silver(**kwargs):
    ti = kwargs["ti"]

    # Load data from Bronze
    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow"
    )
    df = pd.read_sql("SELECT * FROM bronze_customers", conn)

    # Clean data
    initial_rows = len(df)
    df = df.drop_duplicates(subset=["email"])
    df = df[df["email"].str.contains("@")]

    final_rows = len(df)
    dropped = initial_rows - final_rows

    # Write Silver table
    df.to_sql("silver_customers", conn, if_exists="replace", index=False)

    # Return metadata → becomes XCom
    return {
        "active_count": final_rows,
        "dropped_count": dropped,
        "processed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

default_args = {"owner": "airflow"}

with DAG(
    "silver_transform_customers",
    start_date=datetime(2025,1,1),
    schedule_interval=None,
    catchup=False,
) as dag:

    PythonOperator(
        task_id="transform_silver_customers",
        python_callable=transform_silver,
        provide_context=True
    )
