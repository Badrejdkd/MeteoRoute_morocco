
"""R4 - Orchestration de la validation ML historique."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)

PROJECT_ROOT = "/opt/meteoroute"

with DAG(
    dag_id="ml_vigilance",
    description="Validation des résultats ML historiques R3",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "R4-sofia-orchestration",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["R4", "ML", "vigilance", "validation"],
) as dag:

    validate_vigilance = SparkSubmitOperator(
        task_id="validate_vigilance",
        application=(
            f"{PROJECT_ROOT}/machine_learning/"
            "inference/validate_r4.py"
        ),
        conn_id="spark_default",
        deploy_mode="client",
        driver_memory="2g",
        conf={
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.executorEnv.PYTHONPATH": PROJECT_ROOT,
            "spark.sql.session.timeZone": "UTC",
            "spark.executor.memory": "1g",
            "spark.executor.cores": "1",
            "spark.cores.max": "2",
            "spark.sql.shuffle.partitions": "8",
        },
        env_vars={"PYTHONPATH": PROJECT_ROOT},
    )
