
"""Orchestration Airflow du Lakehouse Silver et Gold.

Pole R2 - Lakehouse & SIG - MeteoRoute Morocco.

DAGs :
- silver_meteo_archive
- silver_osm_spatial

Le traitement Forecast reste un pipeline Spark Structured Streaming.

Le pipeline meteo historique utilise Spark Standalone.
Les traitements spatiaux utilisent Spark local[2] afin
de respecter les contraintes memoire de l'environnement.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.models.param import Param
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)


# ============================================================
# Configuration generale
# ============================================================

REPO = "/opt/meteoroute"

DEFAULT_ARGS = {
    "owner": "R2-lakehouse-sig",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


# ============================================================
# Configuration Spark Standalone
# ============================================================

SPARK_CONF = {
    "spark.executor.memory": "1g",
    "spark.executor.cores": "1",
    "spark.cores.max": "2",
    "spark.sql.shuffle.partitions": "32",
    "spark.memory.storageFraction": "0.2",
    "spark.sql.session.timeZone": "UTC",
    "spark.driver.host": "airflow-scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.executorEnv.PYTHONPATH": REPO,
}


# ============================================================
# Configuration Spark locale pour les traitements spatiaux
# ============================================================
#
# Le master local[2] est fourni par la connexion spark_local.
#
# Cette configuration evite la fragmentation de la memoire
# entre plusieurs JVM d'executors.
#
# Les traitements lourds disposent d'un driver de 4 Gio.

SPARK_LOCAL_CONF = {
    "spark.sql.shuffle.partitions": "32",
    "spark.memory.storageFraction": "0.2",
    "spark.sql.session.timeZone": "UTC",
    "spark.driver.host": "airflow-scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
}


# ============================================================
# Airflow Datasets - Bronze (R1)
# ============================================================

BRONZE_METEO_ARCHIVE = Dataset(
    "s3a://bronze/meteo_archive_raw"
)

BRONZE_OSM_ROADS = Dataset(
    "s3a://bronze/osm_roads_raw"
)


# ============================================================
# Airflow Datasets - Silver (R2)
# ============================================================

SILVER_METEO_HOURLY = Dataset(
    "s3a://silver/meteo_hourly"
)

SILVER_OSM_ROADS = Dataset(
    "s3a://silver/osm_roads"
)

SILVER_ZONE_BUFFERS = Dataset(
    "s3a://silver/zone_buffers"
)


# ============================================================
# Airflow Datasets - Gold (R2)
# ============================================================

GOLD_BRIDGE_ZONE_ROAD = Dataset(
    "s3a://gold/bridge_zone_road"
)


# ============================================================
# DAG 1 - Meteo historique Bronze -> Silver
# ============================================================

with DAG(
    dag_id="silver_meteo_archive",
    description=(
        "Transformation de la meteo historique Bronze "
        "vers Silver avec validation et quarantaine"
    ),
    start_date=datetime(2026, 11, 1),
    schedule=[BRONZE_METEO_ARCHIVE],
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=[
        "meteoroute",
        "silver",
        "open-meteo",
        "quality",
        "R2",
    ],
    doc_md=__doc__,
) as silver_meteo_dag:

    meteo_archive_to_silver = SparkSubmitOperator(
        task_id="meteo_archive_to_silver",
        conn_id="spark_default",
        application=(
            f"{REPO}/processing/batch/"
            "meteo_archive_to_silver.py"
        ),
        name="meteo_archive_to_silver",
        deploy_mode="client",
        driver_memory="2g",
        conf=SPARK_CONF,
        application_args=[
            "--bronze-table",
            "s3a://bronze/meteo_archive_raw",
            "--silver-table",
            "s3a://silver/meteo_hourly",
        ],
        execution_timeout=timedelta(minutes=45),
        inlets=[BRONZE_METEO_ARCHIVE],
        outlets=[SILVER_METEO_HOURLY],
    )


# ============================================================
# DAG 2 - OSM Bronze -> Silver -> Gold SIG
# ============================================================

with DAG(
    dag_id="silver_osm_spatial",
    description=(
        "Validation des routes OSM, construction des "
        "buffers geographiques et jointure spatiale Gold"
    ),
    start_date=datetime(2026, 11, 1),
    schedule=[BRONZE_OSM_ROADS],
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=[
        "meteoroute",
        "silver",
        "gold",
        "osm",
        "spatial",
        "R2",
    ],
    params={
        "radius_km": Param(
            10.0,
            type="number",
            exclusiveMinimum=0,
            description="Rayon du buffer en kilometres",
        ),
    },
    doc_md=__doc__,
) as silver_osm_dag:

    # --------------------------------------------------------
    # Tache 1 - Routes OSM Bronze -> Silver
    # --------------------------------------------------------

    osm_roads_to_silver = SparkSubmitOperator(
        task_id="osm_roads_to_silver",
        conn_id="spark_local",
        application=(
            f"{REPO}/processing/batch/"
            "osm_roads_to_silver.py"
        ),
        name="osm_roads_to_silver",
        deploy_mode="client",
        driver_memory="4g",
        conf=SPARK_LOCAL_CONF,
        application_args=[
            "--bronze-table",
            "s3a://bronze/osm_roads_raw",
            "--silver-table",
            "s3a://silver/osm_roads",
        ],
        execution_timeout=timedelta(minutes=60),
        inlets=[BRONZE_OSM_ROADS],
        outlets=[SILVER_OSM_ROADS],
    )

    # --------------------------------------------------------
    # Tache 2 - Construction des buffers
    # --------------------------------------------------------

    build_zone_buffers = SparkSubmitOperator(
        task_id="build_zone_buffers",
        conn_id="spark_local",
        application=(
            f"{REPO}/spatial/build_zone_buffers.py"
        ),
        name="build_zone_buffers",
        deploy_mode="client",
        driver_memory="2g",
        conf=SPARK_LOCAL_CONF,
        application_args=[
            "--radius-km",
            "{{ params.radius_km }}",
            "--silver-table",
            "s3a://silver/zone_buffers",
        ],
        execution_timeout=timedelta(minutes=30),
        outlets=[SILVER_ZONE_BUFFERS],
    )

    # --------------------------------------------------------
    # Tache 3 - Construction du bridge Gold
    # --------------------------------------------------------

    build_bridge_zone_road = SparkSubmitOperator(
        task_id="build_bridge_zone_road",
        conn_id="spark_local",
        application=(
            f"{REPO}/spatial/build_bridge_zone_road.py"
        ),
        name="build_bridge_zone_road",
        deploy_mode="client",
        driver_memory="4g",
        conf=SPARK_LOCAL_CONF,
        application_args=[
            "--radius-km",
            "{{ params.radius_km }}",
            "--roads-table",
            "s3a://silver/osm_roads",
            "--buffers-table",
            "s3a://silver/zone_buffers",
            "--gold-table",
            "s3a://gold/bridge_zone_road",
            "--report-root",
            "s3a://gold/_reports/bridge_zone_road",
        ],
        execution_timeout=timedelta(minutes=60),
        inlets=[
            SILVER_OSM_ROADS,
            SILVER_ZONE_BUFFERS,
        ],
        outlets=[GOLD_BRIDGE_ZONE_ROAD],
    )

    # --------------------------------------------------------
    # Dependances entre les taches
    # --------------------------------------------------------

    (
        osm_roads_to_silver
        >> build_zone_buffers
        >> build_bridge_zone_road
    )
