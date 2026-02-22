"""
GOLD LAYER DAG
--------------
Gold = Analytics Layer (Star Schema)
We build:
✔ dim_customer  → cleaned master data
✔ fact_customer_activity → fake analytics fact table
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import random
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1)
}

def build_gold_layer():

    hook = PostgresHook(postgres_conn_id="postgres_data")
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Load cleaned Silver data
    df = pd.read_sql("SELECT * FROM silver_customers;", conn)

    # --- DIMENSION TABLE ---
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS dim_customer (
        customer_sk SERIAL PRIMARY KEY,
        customer_id INT,
        full_name VARCHAR(150),
        email VARCHAR(255),
        phone VARCHAR(30),
        gender VARCHAR(20),
        city VARCHAR(100),
        state VARCHAR(100),
        country VARCHAR(100),
        segment VARCHAR(20),
        sign_up_date DATE,
        status VARCHAR(20),
        last_updated_at TIMESTAMP
    );
    """)

    cursor.execute("TRUNCATE TABLE dim_customer;")

    # Insert cleaned customer dimension rows
    for _, row in df.iterrows():
        full_name = f"{row['first_name']} {row['last_name']}"
        cursor.execute("""
            INSERT INTO dim_customer (
                customer_id, full_name, email, phone, gender,
                city, state, country, segment, sign_up_date,
                status, last_updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
        """, (
            row["customer_id"], full_name, row["email"], row["phone"], row["gender"],
            row["city"], row["state"], row["country"], row["segment"],
            row["sign_up_date"], row["status"], datetime.now()
        ))

    # --- FACT TABLE ---
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS fact_customer_activity (
        activity_id SERIAL PRIMARY KEY,
        customer_sk INT REFERENCES dim_customer(customer_sk),
        activity_date DATE,
        page_views INT,
        purchases INT,
        revenue NUMERIC(10,2)
    );
    """)

    cursor.execute("TRUNCATE TABLE fact_customer_activity;")

    # Load SKs
    dim_df = pd.read_sql("SELECT * FROM dim_customer;", conn)

    # Insert random fact records
    for _, row in dim_df.iterrows():
        activity_date = datetime(2024, 1, 1) + timedelta(days=random.randint(1, 365))
        page_views = random.randint(1, 20)
        purchases = random.randint(0, 3)
        revenue = purchases * random.choice([99, 149, 199, 249])

        cursor.execute("""
            INSERT INTO fact_customer_activity (
                customer_sk, activity_date, page_views, purchases, revenue
            ) VALUES (%s, %s, %s, %s, %s);
        """, (
            row["customer_sk"], activity_date, page_views, purchases, revenue
        ))

    conn.commit()
    cursor.close()
    conn.close()

    print("Gold layer build complete (dim + fact).")

# DAG definition
with DAG(
    dag_id="gold_build_customers",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Build Gold Layer Star Schema"
) as dag:

    build = PythonOperator(
        task_id="build_gold_customers",
        python_callable=build_gold_layer
    )

    build
