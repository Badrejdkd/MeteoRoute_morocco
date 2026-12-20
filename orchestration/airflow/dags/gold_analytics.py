
"""R4 - Orchestration des traitements analytiques Gold."""

from datetime import datetime, timedelta

from airflow import DAG, Dataset
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)


PROJECT_ROOT = "/opt/meteoroute"

# ==========================================
# DATASETS
# ==========================================

SILVER_METEO = Dataset("s3a://silver/meteo_hourly")
SILVER_FORECAST_TABLE = "s3a://silver/meteo_forecast"

# Architecture Lambda : la voie temps réel (Forecast Silver) rejoint l'historique dans Gold.
# --forecast-optional garde le DAG utilisable tant que le streaming n'a rien publié.
FORECAST_ARGS = ["--forecast-table", SILVER_FORECAST_TABLE, "--forecast-optional"]

GOLD_DIM_ZONE = Dataset("s3a://gold/dim_zone")
GOLD_DIM_DATE = Dataset("s3a://gold/dim_date")
GOLD_FACT = Dataset("s3a://gold/fact_meteo_hourly")
GOLD_KPI = Dataset("s3a://gold/kpi_meteo_period")
GOLD_CUBE = Dataset("s3a://gold/cube_meteo_monthly")


# ==========================================
# CONFIGURATION SPARK
# ==========================================

SPARK_CONF = {
    "spark.driver.host": "airflow-scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.executorEnv.PYTHONPATH": PROJECT_ROOT,
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.shuffle.partitions": "8",
    "spark.executor.memory": "1g",
    "spark.executor.cores": "1",
    "spark.cores.max": "2",
}

DEFAULT_ARGS = {
    "owner": "R4-sofia-orchestration",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


# ==========================================
# DAG GOLD ANALYTICS
# ==========================================

with DAG(
    dag_id="gold_analytics",
    description="Orchestration des dimensions, faits, KPI et cubes Gold",
    start_date=datetime(2025, 1, 1),
    schedule=[SILVER_METEO],
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["R4", "gold", "spark", "analytics"],
) as dag:

    build_dimensions = SparkSubmitOperator(
        task_id="build_dimensions",
        application=f"{PROJECT_ROOT}/analytics/build_dimensions.py",
        application_args=FORECAST_ARGS,
        conn_id="spark_default",
        deploy_mode="client",
        driver_memory="2g",
        conf=SPARK_CONF,
        env_vars={"PYTHONPATH": PROJECT_ROOT},
        outlets=[GOLD_DIM_ZONE, GOLD_DIM_DATE],
    )

    build_facts = SparkSubmitOperator(
        task_id="build_facts",
        application=f"{PROJECT_ROOT}/analytics/build_facts.py",
        application_args=FORECAST_ARGS,
        conn_id="spark_default",
        deploy_mode="client",
        driver_memory="2g",
        conf=SPARK_CONF,
        env_vars={"PYTHONPATH": PROJECT_ROOT},
        outlets=[GOLD_FACT],
    )

    build_kpis = SparkSubmitOperator(
        task_id="build_kpis",
        application=f"{PROJECT_ROOT}/analytics/build_kpis.py",
        conn_id="spark_default",
        deploy_mode="client",
        driver_memory="2g",
        conf=SPARK_CONF,
        env_vars={"PYTHONPATH": PROJECT_ROOT},
        outlets=[GOLD_KPI],
    )

    build_cube = SparkSubmitOperator(
        task_id="build_cube",
        application=f"{PROJECT_ROOT}/analytics/cube_spark_sql.py",
        conn_id="spark_default",
        deploy_mode="client",
        driver_memory="2g",
        conf=SPARK_CONF,
        env_vars={"PYTHONPATH": PROJECT_ROOT},
        outlets=[GOLD_CUBE],
    )

    build_dimensions >> build_facts >> build_kpis >> build_cube
