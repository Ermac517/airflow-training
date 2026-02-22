"""
MASTER PIPELINE DAG
-------------------
This DAG orchestrates Bronze → Silver → Gold
using ExternalTaskSensor to WAIT for each DAG to finish.
"""

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta
from common.default_args import default_args


with DAG(
    dag_id="master_customer_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Master pipeline for Bronze → Silver → Gold"
) as dag:

    start = EmptyOperator(task_id="start")

    # Trigger Bronze DAG
    trigger_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze",
        trigger_dag_id="bronze_load_customers"
    )

    # WAIT for Bronze to finish
    wait_bronze = ExternalTaskSensor(
        task_id="wait_for_bronze",
        external_dag_id="bronze_load_customers",
        external_task_id="load_bronze_customers",
        poke_interval=10,         # check every 10 sec
        timeout=600,              # 10 minutes timeout
        mode="poke"
    )

    # Trigger Silver DAG
    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver",
        trigger_dag_id="silver_transform_customers"
    )

    # WAIT for Silver to finish
    wait_silver = ExternalTaskSensor(
        task_id="wait_for_silver",
        external_dag_id="silver_transform_customers",
        external_task_id="transform_silver_customers",
        poke_interval=10,
        timeout=600,
        mode="poke"
    )

    # Trigger Gold DAG
    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold",
        trigger_dag_id="gold_build_customers"
    )

    # WAIT for Gold to finish
    wait_gold = ExternalTaskSensor(
        task_id="wait_for_gold",
        external_dag_id="gold_build_customers",
        external_task_id="build_gold_customers",
        poke_interval=10,
        timeout=600,
        mode="poke"
    )

    end = EmptyOperator(task_id="end")

    # Workflow
    (
        start
        >> trigger_bronze >> wait_bronze
        >> trigger_silver >> wait_silver
        >> trigger_gold >> wait_gold
        >> end
    )



