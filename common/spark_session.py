"""Création de la SparkSession.

Delta Lake, S3A/MinIO, UTC et la supervision sont déjà configurés dans
spark-defaults.conf (monté par docker-compose dans /opt/spark-conf). Ce module
ajoute seulement le nom de l'application et quelques options propres au job.
"""

from __future__ import annotations


def get_spark(app_name: str, extra_conf: dict[str, str] | None = None):
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def table_format() -> str:
    """Format des tables Bronze : toujours Delta en production.

    BRONZE_TABLE_FORMAT=parquet sert uniquement aux tests locaux sans les jars Delta.
    """
    from common import settings

    return settings.env("BRONZE_TABLE_FORMAT", "delta")


def table_exists(spark, path: str, fmt: str | None = None) -> bool:
    fmt = fmt or table_format()
    if fmt == "delta":
        return delta_table_exists(spark, path)
    try:
        spark.read.format(fmt).load(path).limit(0).collect()
        return True
    except Exception:  # noqa: BLE001
        return False


def delta_table_exists(spark, path: str) -> bool:
    try:
        from delta.tables import DeltaTable

        return DeltaTable.isDeltaTable(spark, path)
    except Exception:  # noqa: BLE001 - chemin absent, bucket vide...
        return False
