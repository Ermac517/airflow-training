"""
Gold Layer With XCom
--------------------
Reads cleaned data AND metadata from Silver.
Stores metadata into audit table (real-world use case).
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2
import pandas as pd

def build_gold(**kwargs):
    ti = kwargs["ti"]

    # 1️⃣ Pull metadata from Silver task (XCom)
    metadata = ti.xcom_pull(
        dag_id="silver_transform_customers_xom",
        task_ids="transform_silver_customers"
    )

    print("Received metadata from Silver:", metadata)

    # Load Silver table
    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow"
    )
    df = pd.read_sql("SELECT * FROM silver_customers", conn)

    # Build Gold tables
    df_dim = df[["customer_id", "name", "city"]]
    df_fact = df[["customer_id", "last_purchase_date"]]

    df_dim.to_sql("dim_customer", conn, if_exists="replace", index=False)
    df_fact.to_sql("fact_customer", conn, if_exists="replace", index=False)

    # 2️⃣ Store metadata into audit table
    audit_df = pd.DataFrame([metadata])
    audit_df.to_sql("etl_audit_log", conn, if_exists="append", index=False)

default_args = {"owner": "airflow"}

with DAG(
    "gold_build_customers",
    start_date=datetime(2025,1,1),
    schedule_interval=None,
    catchup=False,
) as dag:

    PythonOperator(
        task_id="build_gold_customers",
        python_callable=build_gold,
        provide_context=True
    )
