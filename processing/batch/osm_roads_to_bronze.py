"""Voie batch — tronçons routiers OSM (landing Parquet) -> table Delta Bronze.

Étape 2/2 après ingestion/osm/download_geofabrik.py.

Entrée  : s3a://bronze/landing/osm/snapshot_date=*/sha256=*/manifest.json + roads.parquet
Sortie  : s3a://bronze/osm_roads_raw   (Delta, append-only, partitionné par snapshot_date)
Grain   : 1 ligne = 1 tronçon OSM d'un snapshot donné. Aucun filtrage par classe de route :
          la sélection des classes utiles et la validation des géométries se font en Silver.

Idempotent : un snapshot (même SHA-256 de fichier) déjà présent n'est jamais réinséré.

    spark-submit processing/batch/osm_roads_to_bronze.py
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import settings
from common.spark_session import get_spark, table_exists, table_format

JOB_NAME = "osm_roads_to_bronze"

# Attributs Geofabrik "free" de la couche roads et leur type cible en Bronze.
# osm_id passe en texte : BIGINT en GeoPackage, VARCHAR en Shapefile.
ROAD_ATTRIBUTES = {
    "osm_id": "string",
    "code": "int",
    "fclass": "string",
    "name": "string",
    "ref": "string",
    "oneway": "string",
    "maxspeed": "int",
    "layer": "int",
    "bridge": "string",
    "tunnel": "string",
}

BRONZE_COLUMNS = [
    "snapshot_date", "snapshot_sha256", *ROAD_ATTRIBUTES, "geometry_wkb", "geometry_crs",
    "layer_name", "source_format", "source_file", "source_url", "downloaded_at_utc",
    "run_id", "license", "attribution", "extra_attributes", "bronze_ingested_at_utc",
    "bronze_job",
]


def normalize_roads(roads: DataFrame, manifest: dict) -> DataFrame:
    """Aligne une couche roads (GPKG ou SHP) sur le contrat Bronze (fonction pure, testée)."""
    lower = {c.lower(): c for c in roads.columns}
    selected = []
    for name, dtype in ROAD_ATTRIBUTES.items():
        if name in lower:
            selected.append(F.col(lower[name]).cast(dtype).alias(name))
        else:
            selected.append(F.lit(None).cast(dtype).alias(name))

    known = set(ROAD_ATTRIBUTES) | {"geometry_wkb"}
    extras = [c for c in roads.columns if c.lower() not in known]
    extra_col = (F.to_json(F.struct(*[F.col(c).cast("string").alias(c) for c in extras]))
                 if extras else F.lit(None).cast("string"))

    return roads.select(
        F.to_date(F.lit(manifest["snapshot_date"])).alias("snapshot_date"),
        F.lit(manifest["sha256"]).alias("snapshot_sha256"),
        *selected,
        F.col("geometry_wkb"),
        F.lit(manifest.get("crs")).cast("string").alias("geometry_crs"),
        F.lit(manifest.get("layer_name")).alias("layer_name"),
        F.lit(manifest.get("format")).alias("source_format"),
        F.lit(manifest.get("file_name")).alias("source_file"),
        F.lit(manifest.get("final_url") or manifest.get("source_url")).alias("source_url"),
        F.to_timestamp(F.lit(manifest.get("downloaded_at_utc"))).alias("downloaded_at_utc"),
        F.lit(manifest.get("run_id")).alias("run_id"),
        F.lit(manifest.get("license")).alias("license"),
        F.lit(manifest.get("attribution")).alias("attribution"),
        extra_col.alias("extra_attributes"),
        F.current_timestamp().alias("bronze_ingested_at_utc"),
        F.lit(JOB_NAME).alias("bronze_job"),
    ).select(*BRONZE_COLUMNS)


def list_manifests(spark: SparkSession, landing_root: str) -> list[dict]:
    try:
        df = spark.read.option("multiLine", "true").json(
            f"{landing_root}/snapshot_date=*/sha256=*/manifest.json")
    except Exception as exc:  # noqa: BLE001 - aucun fichier
        print(f"[{JOB_NAME}] Aucun manifeste OSM ({str(exc).splitlines()[0]})")
        return []
    return [row.asDict(recursive=True) for row in df.collect()]


def already_loaded(spark: SparkSession, table: str) -> set[str]:
    fmt = table_format()
    if not table_exists(spark, table, fmt):
        return set()
    rows = spark.read.format(fmt).load(table).select("snapshot_sha256").distinct().collect()
    return {r["snapshot_sha256"] for r in rows}


def parquet_path(landing_root: str, manifest: dict) -> str:
    # Reconstruit le chemin depuis la racine fournie (permet les tests en local)
    relative = manifest["parquet_object"].split(settings.LANDING_OSM_PREFIX + "/", 1)[-1]
    return f"{landing_root}/{relative}"


def run(spark: SparkSession, landing_root: str, table: str) -> int:
    manifests = list_manifests(spark, landing_root)
    done = already_loaded(spark, table)
    todo = [m for m in manifests if m["sha256"] not in done]
    if not todo:
        print(f"[{JOB_NAME}] Rien de nouveau ({len(manifests)} snapshot(s) déjà en Bronze)")
        return 0

    total = 0
    for manifest in sorted(todo, key=lambda m: m["snapshot_date"]):
        roads = spark.read.parquet(parquet_path(landing_root, manifest))
        bronze = normalize_roads(roads, manifest)
        bronze.write.format(table_format()).mode("append").partitionBy("snapshot_date").save(table)
        count = manifest.get("feature_count") or bronze.count()
        total += count
        print(f"[{JOB_NAME}] snapshot {manifest['snapshot_date']} ({manifest['sha256'][:12]}) : "
              f"{count} tronçons -> {table}")
    return total


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--landing-root", default=None)
    parser.add_argument("--table", default=None)
    args = parser.parse_args(argv)
    landing_root = args.landing_root or settings.bronze_uri(settings.LANDING_OSM_PREFIX)
    table = args.table or settings.bronze_uri(settings.TABLE_OSM_ROADS)
    spark = get_spark(JOB_NAME, {
        "spark.databricks.delta.properties.defaults.appendOnly": "true",
    })
    try:
        run(spark, landing_root, table)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
