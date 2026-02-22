"""
SILVER LAYER DAG
----------------
Silver = CLEANED + STANDARDIZED + VALIDATED data.
Here students learn:
✔ Email validation
✔ Name formatting
✔ Removing inactive customers
✔ Phone cleanup
✔ City/State normalization
✔ Adding ETL audit columns
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import re
from datetime import datetime

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1)
}

def clean_email(email):
    """Return email only if it matches VALID email pattern."""
    pattern = r"[^@]+@[^@]+\.[^@]+"
    return email if re.match(pattern, email) else None

def clean_and_transform():

    # Connect to PostgreSQL (silver reads from bronze)
    hook = PostgresHook(postgres_conn_id="postgres_data")
    conn = hook.get_conn()

    # Load all Bronze records
    df = pd.read_sql("SELECT * FROM bronze_customers;", conn)

    # --- SILVER CLEANING TRANSFORMATIONS ---
    df["first_name"] = df["first_name"].str.title()
    df["last_name"] = df["last_name"].str.title()

    df["city"] = df["city"].str.title()
    df["state"] = df["state"].str.title()
    df["country"] = df["country"].str.title()

    df["email"] = df["email"].apply(clean_email)
    df = df[df["email"].notnull()]  # Drop invalid emails

    df["phone"] = df["phone"].str.replace("-", " ")

    df = df[df["status"] == "Active"]  # Keep only active customers

    df["updated_at"] = datetime.now()
    df["source_layer"] = "silver"

    # --- CREATE SILVER TABLE ---
    cursor = conn.cursor()
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS silver_customers (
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
        segment VARCHAR(20),
        updated_at TIMESTAMP,
        source_layer VARCHAR(20)
    );
    """)

    cursor.execute("TRUNCATE TABLE silver_customers;")

    # Insert silver rows
    insert_sql = """
        INSERT INTO silver_customers (
            customer_id, first_name, last_name, email, phone, age, gender,
            city, state, country, sign_up_date, status, segment,
            updated_at, source_layer
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """

    for _, row in df.iterrows():
        cursor.execute(insert_sql, tuple(row))

    conn.commit()
    cursor.close()
    conn.close()

    print(f"Silver transformation complete. Final rows: {len(df)}")

# DAG wrapper
with DAG(
    dag_id="silver_transform_customers",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Clean Bronze data into Silver Layer"
) as dag:

    transform = PythonOperator(
        task_id="transform_silver_customers",
        python_callable=clean_and_transform
    )

    transform
