"""DAG Airflow de la partie « Sources -> Bronze » (pôle R1 Ingestion & flux).

bronze_meteo_archive : Open-Meteo archive -> landing MinIO -> Delta bronze/meteo_archive_raw
bronze_osm_roads     : Geofabrik Maroc -> landing MinIO -> Delta bronze/osm_roads_raw

La voie Forecast n'a pas de DAG : elle tourne en continu (NiFi -> Kafka -> spark-streaming).

Raccordement avec les autres pôles : chaque DAG publie un Dataset Airflow à la fin.
Le DAG Silver (R2) n'a qu'à déclarer `schedule=[BRONZE_METEO_ARCHIVE]` pour démarrer
automatiquement après chaque nouvel import, sans modifier ce fichier.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

REPO = "/opt/meteoroute"

BRONZE_METEO_ARCHIVE = Dataset("s3a://bronze/meteo_archive_raw")
BRONZE_OSM_ROADS = Dataset("s3a://bronze/osm_roads_raw")

DEFAULT_ARGS = {
    "owner": "R1-ingestion",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# Ressources demandées au cluster Spark (worker : 2 cœurs / 2 Go par défaut)
SPARK_CONF = {
    "spark.executor.memory": "1g",
    "spark.executor.cores": "1",
    "spark.cores.max": "2",
}

# ----------------------------------------------------------------------------------------
with DAG(
    dag_id="bronze_meteo_archive",
    description="Open-Meteo Historical API -> landing -> Delta bronze/meteo_archive_raw",
    start_date=datetime(2026, 11, 1),
    schedule=None,                 # déclenchement manuel (import initial puis rattrapage)
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["meteoroute", "bronze", "open-meteo", "R1"],
    params={
        "start_date": Param("2021-01-01", type="string", format="date",
                            description="Début inclus (2021-2025 = historique complet du CDC)"),
        "end_date": Param("2025-12-31", type="string", format="date", description="Fin incluse"),
        "zone_ids": Param(None, type=["null", "string"],
                          description="Vide = toutes les zones, sinon codes sans espace : CAS,TNG"),
        "chunk": Param("year", enum=["year", "month"]),
        "model": Param("best_match", type="string"),
        "force": Param(False, type="boolean", description="Recollecter les blocs déjà présents"),
    },
    doc_md=__doc__,
) as archive_dag:
    run_id = "archive_{{ ts_nodash }}"

    collect = BashOperator(
        task_id="collect_archive_to_landing",
        cwd=REPO,
        bash_command=(
            "python -m ingestion.open_meteo.collect_archive"
            " --start {{ params.start_date }} --end {{ params.end_date }}"
            " --chunk {{ params.chunk }} --model {{ params.model }}"
            f" --run-id {run_id}"
            "{% if params.zone_ids %} --zone-ids {{ params.zone_ids }}{% endif %}"
            "{% if params.force %} --force{% endif %}"
        ),
    )

    to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze_delta",
        conn_id="spark_default",
        application=f"{REPO}/processing/batch/meteo_archive_to_bronze.py",
        application_args=["--run-id", run_id],
        name="meteo_archive_to_bronze",
        conf=SPARK_CONF,
        # même si quelques blocs ont échoué, ceux qui ont réussi vont en Bronze ;
        # le run reste en échec pour signaler le problème
        trigger_rule="all_done",
        outlets=[BRONZE_METEO_ARCHIVE],
    )

    collect >> to_bronze

# ----------------------------------------------------------------------------------------
with DAG(
    dag_id="bronze_osm_roads",
    description="Geofabrik Maroc (GeoPackage) -> landing -> Delta bronze/osm_roads_raw",
    start_date=datetime(2026, 11, 1),
    schedule=None,                 # import initial ; passer à "@monthly" pour une mise à jour planifiée
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["meteoroute", "bronze", "osm", "R1"],
    params={
        "format": Param("gpkg", enum=["gpkg", "shp"], description="shp = repli Shapefile"),
        "force": Param(False, type="boolean", description="Réimporter un snapshot identique"),
    },
    doc_md=__doc__,
) as osm_dag:
    download = BashOperator(
        task_id="download_geofabrik_to_landing",
        cwd=REPO,
        bash_command=(
            "python -m ingestion.osm.download_geofabrik --format {{ params.format }}"
            "{% if params.force %} --force{% endif %}"
        ),
        execution_timeout=timedelta(minutes=45),
    )

    to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze_delta",
        conn_id="spark_default",
        application=f"{REPO}/processing/batch/osm_roads_to_bronze.py",
        name="osm_roads_to_bronze",
        conf=SPARK_CONF,
        outlets=[BRONZE_OSM_ROADS],
    )

    download >> to_bronze
