"""Voie batch — réponses Open-Meteo archive (landing MinIO) -> table Delta Bronze.

Étape 2/2 après ingestion/open_meteo/collect_archive.py.

Entrée  : s3a://bronze/landing/open_meteo_archive/run_id=*/manifest_*.jsonl  (métadonnées)
          s3a://bronze/landing/open_meteo_archive/run_id=*/zone_id=*/*.json   (réponses brutes)
Sortie  : s3a://bronze/meteo_archive_raw  (Delta, append-only)
Grain   : 1 ligne = 1 réponse API (zone x bloc de période), payload JSON d'origine intact.

Idempotent : un fichier déjà présent en Bronze (même landing_object) n'est jamais réinséré.
Lancer deux fois le même lot ne crée donc aucun doublon (CDC §3.3).

    spark-submit processing/batch/meteo_archive_to_bronze.py                 # tous les lots
    spark-submit processing/batch/meteo_archive_to_bronze.py --run-id archive_20261127T150000Z
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.errors import AnalysisException

from common import settings
from common.spark_session import get_spark, table_exists, table_format

JOB_NAME = "meteo_archive_to_bronze"
LANDING_OBJECT_REGEX = r"(landing/open_meteo_archive/.+\.json)$"

MANIFEST_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("endpoint", T.StringType()),
    T.StructField("endpoint_url", T.StringType()),
    T.StructField("data_type", T.StringType()),
    T.StructField("source_model", T.StringType()),
    T.StructField("zone_id", T.StringType()),
    T.StructField("zone_name", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("start_date", T.StringType()),
    T.StructField("end_date", T.StringType()),
    T.StructField("hourly_variables", T.StringType()),
    T.StructField("timezone", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("request_url", T.StringType()),
    T.StructField("http_status", T.IntegerType()),
    T.StructField("fetched_at_utc", T.StringType()),
    T.StructField("elapsed_ms", T.LongType()),
    T.StructField("retry_count", T.IntegerType()),
    T.StructField("landing_object", T.StringType()),
    T.StructField("landing_uri", T.StringType()),
    T.StructField("payload_sha256", T.StringType()),
    T.StructField("payload_bytes", T.LongType()),
    T.StructField("error", T.StringType()),
])

# Contrat de la table Bronze (ordre des colonnes = ordre d'écriture).
BRONZE_COLUMNS = [
    "landing_object", "run_id", "source", "endpoint", "endpoint_url", "data_type",
    "source_model", "zone_id", "zone_name", "latitude", "longitude", "start_date",
    "end_date", "hourly_variables", "timezone", "request_url", "http_status",
    "fetched_at_utc", "elapsed_ms", "retry_count", "landing_uri", "payload_sha256",
    "payload_bytes", "sha256_verified", "payload_json", "bronze_ingested_at_utc",
    "bronze_job",
]


def read_manifests(spark: SparkSession, landing_root: str, run_id: str | None) -> DataFrame:
    run_glob = f"run_id={run_id}" if run_id else "run_id=*"
    return spark.read.schema(MANIFEST_SCHEMA).json(f"{landing_root}/{run_glob}/manifest_*.jsonl")


def read_payloads(spark: SparkSession, landing_root: str, run_id: str | None) -> DataFrame:
    base = f"{landing_root}/run_id={run_id}" if run_id else landing_root
    return (spark.read.format("binaryFile")
            .option("pathGlobFilter", "*.json")
            .option("recursiveFileLookup", "true")
            .load(base)
            .select("path", "content"))


def build_bronze(manifests: DataFrame, payloads: DataFrame) -> DataFrame:
    """Associe chaque réponse brute à ses métadonnées de collecte (fonction pure, testée)."""
    ok = (manifests.filter(F.col("status") == "success")
          .dropDuplicates(["landing_object"]))
    files = payloads.withColumn(
        "landing_object", F.regexp_extract("path", LANDING_OBJECT_REGEX, 1)
    ).filter(F.col("landing_object") != "")

    joined = ok.join(files.select("landing_object", "content"), "landing_object", "inner")
    computed_sha = F.sha2(F.col("content"), 256)
    return joined.select(
        "landing_object", "run_id", "source", "endpoint", "endpoint_url", "data_type",
        "source_model", "zone_id", "zone_name", "latitude", "longitude",
        F.to_date("start_date").alias("start_date"),
        F.to_date("end_date").alias("end_date"),
        "hourly_variables", "timezone", "request_url", "http_status",
        F.to_timestamp("fetched_at_utc").alias("fetched_at_utc"),
        "elapsed_ms", "retry_count", "landing_uri", "payload_sha256", "payload_bytes",
        (computed_sha == F.col("payload_sha256")).alias("sha256_verified"),
        F.decode(F.col("content"), "UTF-8").alias("payload_json"),
        F.current_timestamp().alias("bronze_ingested_at_utc"),
        F.lit(JOB_NAME).alias("bronze_job"),
    ).select(*BRONZE_COLUMNS)


def only_new_rows(df: DataFrame, existing: DataFrame | None, key: str = "landing_object") -> DataFrame:
    if existing is None:
        return df
    return df.join(existing.select(key).distinct(), key, "left_anti")


def run(spark: SparkSession, landing_root: str, table: str, run_id: str | None) -> int:
    try:
        manifests = read_manifests(spark, landing_root, run_id)
        payloads = read_payloads(spark, landing_root, run_id)
    except AnalysisException as exc:
        print(f"[{JOB_NAME}] Aucun fichier à traiter ({str(exc).splitlines()[0]})")
        return 0

    failed = manifests.filter(F.col("status") != "success").count()
    if failed:
        print(f"[{JOB_NAME}] {failed} bloc(s) en échec dans les manifestes (ignorés, voir colonne error)")

    bronze = build_bronze(manifests, payloads)
    fmt = table_format()
    existing = spark.read.format(fmt).load(table) if table_exists(spark, table, fmt) else None
    new_rows = only_new_rows(bronze, existing).cache()
    count = new_rows.count()
    if count == 0:
        print(f"[{JOB_NAME}] Rien de nouveau : Bronze déjà à jour ({table})")
        return 0

    bad_sha = new_rows.filter(~F.col("sha256_verified")).count()
    if bad_sha:
        print(f"[{JOB_NAME}] ATTENTION : {bad_sha} fichier(s) dont l'empreinte ne correspond pas")

    new_rows.write.format(fmt).mode("append").save(table)
    print(f"[{JOB_NAME}] {count} réponse(s) ajoutée(s) dans {table}")
    new_rows.groupBy("zone_id").count().orderBy("zone_id").show(truncate=False)
    return count


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", default=None, help="Traiter un seul lot (défaut : tous)")
    parser.add_argument("--landing-root", default=None)
    parser.add_argument("--table", default=None)
    args = parser.parse_args(argv)

    landing_root = args.landing_root or settings.bronze_uri(settings.LANDING_ARCHIVE_PREFIX)
    table = args.table or settings.bronze_uri(settings.TABLE_METEO_ARCHIVE)
    spark = get_spark(JOB_NAME, {
        # Toute table Delta créée par ce job est append-only (CDC §2.5 : ne pas réécrire Bronze)
        "spark.databricks.delta.properties.defaults.appendOnly": "true",
    })
    try:
        run(spark, landing_root, table, args.run_id)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
