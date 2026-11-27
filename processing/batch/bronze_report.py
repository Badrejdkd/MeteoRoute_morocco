"""Rapport de preuve d'ingestion Bronze (CDC §1.4 et grille de recette §10.1).

Pour chacune des trois tables Bronze : nombre de lignes, zones / snapshots couverts,
dernière ingestion, contrôle d'intégrité SHA-256. Le rapport est affiché et, sauf
--no-save, enregistré en JSON dans s3://bronze/_reports/ (pièce à joindre au rapport).

    spark-submit processing/batch/bronze_report.py
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import settings
from common.spark_session import get_spark, table_exists, table_format

JOB_NAME = "bronze_report"


def _iso(value) -> str | None:
    return value.isoformat() if value is not None else None


def report(spark: SparkSession, root: str | None = None) -> dict:
    root = (root or settings.bronze_root()).rstrip("/")
    fmt = table_format()
    out: dict = {"generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                 "bronze_root": root, "tables": {}}

    path = f"{root}/{settings.TABLE_METEO_ARCHIVE}"
    if table_exists(spark, path, fmt):
        df = spark.read.format(fmt).load(path)
        agg = df.agg(F.count("*").alias("rows"), F.min("start_date").alias("min_date"),
                     F.max("end_date").alias("max_date"),
                     F.max("bronze_ingested_at_utc").alias("last"),
                     F.sum(F.when(~F.col("sha256_verified"), 1).otherwise(0)).alias("bad_sha")).first()
        out["tables"]["meteo_archive_raw"] = {
            "source": "Open-Meteo Historical API (S1, batch)",
            "rows_api_responses": agg["rows"],
            "zones": sorted(r[0] for r in df.select("zone_id").distinct().collect()),
            "period": [_iso(agg["min_date"]), _iso(agg["max_date"])],
            "last_ingestion_utc": _iso(agg["last"]),
            "sha256_mismatches": int(agg["bad_sha"] or 0),
        }
    else:
        out["tables"]["meteo_archive_raw"] = None

    path = f"{root}/{settings.TABLE_METEO_FORECAST}"
    if table_exists(spark, path, fmt):
        df = spark.read.format(fmt).load(path)
        agg = df.agg(F.count("*").alias("rows"), F.max("fetched_at_utc").alias("last_fetch"),
                     F.max("bronze_ingested_at_utc").alias("last")).first()
        by_collector = {f"{r['collector']}/{r['data_type']}": r["count"]
                        for r in df.groupBy("collector", "data_type").count().collect()}
        out["tables"]["meteo_forecast_raw"] = {
            "source": "Open-Meteo Forecast API via NiFi -> Kafka (S1, streaming)",
            "rows_kafka_messages": agg["rows"],
            "zones": sorted(r[0] for r in df.select("zone_id").distinct().collect()),
            "by_collector_and_type": by_collector,
            "last_fetch_utc": _iso(agg["last_fetch"]),
            "last_ingestion_utc": _iso(agg["last"]),
        }
    else:
        out["tables"]["meteo_forecast_raw"] = None

    path = f"{root}/{settings.TABLE_OSM_ROADS}"
    if table_exists(spark, path, fmt):
        df = spark.read.format(fmt).load(path)
        snapshots = [
            {"snapshot_date": _iso(r["snapshot_date"]), "sha256": r["snapshot_sha256"],
             "segments": r["count"]}
            for r in df.groupBy("snapshot_date", "snapshot_sha256").count()
                       .orderBy("snapshot_date").collect()
        ]
        top = {r["fclass"]: r["count"] for r in
               df.groupBy("fclass").count().orderBy(F.desc("count")).limit(12).collect()}
        out["tables"]["osm_roads_raw"] = {
            "source": "OpenStreetMap / Geofabrik Maroc (S2, batch SIG)",
            "snapshots": snapshots,
            "top_fclass": top,
            "attribution": "© OpenStreetMap contributors (ODbL)",
        }
    else:
        out["tables"]["osm_roads_raw"] = None
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--no-save", action="store_true", help="Ne pas écrire le JSON dans MinIO")
    args = parser.parse_args(argv)
    spark = get_spark(JOB_NAME)
    try:
        result = report(spark)
    finally:
        spark.stop()
    text = json.dumps(result, ensure_ascii=False, indent=2)
    print(text)
    if not args.no_save:
        from common import storage

        key = f"_reports/bronze_report_{result['generated_at_utc'].replace(':', '')}.json"
        storage.put_bytes(key, text.encode("utf-8"), "application/json")
        print(f"[{JOB_NAME}] rapport enregistré : s3://{settings.bronze_bucket()}/{key}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
