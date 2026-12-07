"""Aperçu R1/R2 en mémoire sur le pilote CAS : aucune écriture Delta/S3."""
import argparse

from pyspark.sql import functions as F

from common.spark_session import get_spark
from processing.batch import meteo_archive_to_bronze as bronze
from processing.batch import meteo_archive_to_silver as silver


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    if not args.bucket.startswith("meteoroute-r37c-cas-") or not args.run_id.startswith("r37c_cas_"):
        raise ValueError("Bucket ou run pilote inattendu")
    landing = f"s3a://{args.bucket}/landing/open_meteo_archive"
    spark = get_spark("r37c-cas-r2-preview", {"spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        manifests = bronze.read_manifests(spark, landing, args.run_id)
        payloads = bronze.read_payloads(spark, landing, args.run_id)
        blocks = bronze.build_bronze(manifests, payloads).cache()
        assert blocks.count() == 1 and blocks.filter(~F.col("sha256_verified")).count() == 0
        print("OK Bronze R1 : un bloc et SHA-256 vérifié, sans écriture", flush=True)
        structural = silver.validate_structure(silver.parse_payloads(blocks)).cache()
        valid_blocks, rejected_blocks = silver.split_valid_blocks(structural)
        assert valid_blocks.count() == 1 and rejected_blocks.count() == 0
        print("OK R2 : structure, UTC, unités et 168 heures attendues", flush=True)
        checked = silver.validate_observations(silver.flatten_hourly(valid_blocks)).cache()
        valid, rejected = silver.split_valid_observations(checked)
        assert valid.count() == 168 and rejected.count() == 0
        print("OK R2 : 168 observations valides, 0 rejet", flush=True)
        gx = silver.run_quality_checks(valid)
        if not gx.get("success"):
            raise ValueError("Contrôles GX du pilote échoués")
        coverage = silver.check_temporal_coverage(valid)
        if coverage["success"] or coverage["zones_covered"] != 1 or len(coverage["missing_zones"]) != 14:
            raise AssertionError("Le pilote incomplet ne doit pas satisfaire la couverture R2")
        print("OK : couverture R2 complète non satisfaite, aucune publication Silver", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
