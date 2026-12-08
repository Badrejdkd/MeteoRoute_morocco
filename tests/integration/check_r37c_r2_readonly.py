"""Contrôles en lecture seule des tables Delta R2 requises par R3.

Ne crée aucune table ni rapport sur MinIO. Les quatre chemins et versions Delta
peuvent être fournis pour contrôler une restauration isolée avant toute promotion.
"""
import argparse
from urllib.parse import urlparse

from delta.tables import DeltaTable
from pyspark.sql import functions as F, types as T

from common import storage
from common.spark_session import get_spark
from common.settings import DEFAULT_MODEL
from common.zones import load_zones

TABLES = {
    "meteo": "s3a://silver/meteo_hourly",
    "roads": "s3a://silver/osm_roads",
    "buffers": "s3a://silver/zone_buffers",
    "bridge": "s3a://gold/bridge_zone_road",
}
SCHEMAS = {
    "meteo": {**{x: T.StringType for x in ("zone_id", "data_type", "source_model", "quality_status", "landing_object", "payload_sha256", "silver_job")},
              **{x: T.TimestampType for x in ("valid_time_utc", "fetched_at_utc", "silver_ingested_at_utc")},
              **{x: T.DoubleType for x in ("temperature_c", "relative_humidity_pct", "precipitation_mm", "wind_speed_kmh", "wind_gusts_kmh")},
              "weather_code": T.IntegerType},
    "roads": {**{x: T.StringType for x in ("road_segment_id", "snapshot_sha256", "osm_id", "geometry_sha256", "quality_status", "geometry_crs", "source_url", "license")},
              "snapshot_date": T.DateType, "geometry_wkb": T.BinaryType},
    "buffers": {**{x: T.StringType for x in ("zone_id", "buffer_method", "quality_status", "geometry_crs")},
                "buffer_radius_km": T.DoubleType, "geometry_wkb": T.BinaryType},
    "bridge": {**{x: T.StringType for x in ("zone_id", "road_segment_id", "snapshot_sha256", "quality_status", "geometry_crs", "license", "attribution")},
               "snapshot_date": T.DateType, "buffer_radius_km": T.DoubleType,
               "intersection_wkb": T.BinaryType, "intersection_length_m": T.DoubleType, "coverage_ratio": T.DoubleType},
}
KEYS = {"meteo": ["zone_id", "valid_time_utc", "data_type", "source_model"],
        "roads": ["snapshot_sha256", "osm_id", "geometry_sha256"],
        "buffers": ["zone_id", "buffer_radius_km"],
        "bridge": ["zone_id", "road_segment_id", "snapshot_sha256", "buffer_radius_km"]}


def check_schema(name, schema):
    fields = {f.name: f.dataType for f in schema.fields}
    missing = sorted(set(SCHEMAS[name]) - set(fields))
    wrong = sorted(f"{c}: {fields[c].simpleString()} attendu {cls().simpleString()}"
                   for c, cls in SCHEMAS[name].items() if c in fields and not isinstance(fields[c], cls))
    if missing or wrong:
        raise ValueError(f"{name} schéma incompatible : colonnes absentes={missing}, types={wrong}")


def validate_s3a_uri(uri):
    p = urlparse(uri)
    if p.scheme != "s3a" or not p.netloc or not p.path.strip("/") or p.query or p.fragment:
        raise ValueError("Chemin de table s3a://bucket/préfixe obligatoire, sans query ni fragment")
    return p.netloc, p.path.strip("/")


def require_delta_logs(paths, client):
    missing = []
    for name, uri in paths.items():
        bucket, prefix = validate_s3a_uri(uri)
        result = client.list_objects_v2(Bucket=bucket, Prefix=prefix + "/_delta_log/", MaxKeys=1)
        if not result.get("KeyCount", 0):
            missing.append(f"{name} ({uri})")
    if missing:
        raise ValueError("Journaux Delta absents : " + ", ".join(missing))


def inspect_basic(name, df):
    check_schema(name, df.schema)
    keys = KEYS[name]
    total = df.count()
    print(f"{name}: lignes={total} schéma={df.schema.simpleString()}", flush=True)
    expressions = [F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in SCHEMAS[name]]
    nulls = df.agg(*expressions).first().asDict()
    print(f"{name}: valeurs nulles colonnes contrôlées={nulls}", flush=True)
    print(f"{name}: taux de nullité={ {k: v / total if total else None for k, v in nulls.items()} }", flush=True)
    if any(nulls[c] for c in SCHEMAS[name]):
        raise ValueError(f"{name}: valeur critique nulle")
    if df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{name}: clé dupliquée {keys}")
    if not df.limit(1).count():
        raise ValueError(f"{name}: table vide")


def inspect_meteo(df, source_model, zones):
    if df.filter(~F.col("data_type").eqNullSafe(F.lit("historical"))).limit(1).count():
        raise ValueError("meteo: data_type non historique")
    print("meteo: répartition data_type/source_model", flush=True)
    df.groupBy("data_type", "source_model").count().orderBy("source_model").show(truncate=False)
    selected = df.filter(F.col("source_model") == source_model)
    if not selected.limit(1).count():
        raise ValueError("meteo: source_model sélectionné absent")
    invalid = (~F.col("quality_status").eqNullSafe(F.lit("valid")) |
               (F.col("valid_time_utc") != F.date_trunc("hour", F.col("valid_time_utc"))) |
               ~F.col("payload_sha256").rlike("^[a-f0-9]{64}$") |
               (F.length(F.trim("landing_object")) == 0))
    for col in ("temperature_c", "relative_humidity_pct", "precipitation_mm", "wind_speed_kmh", "wind_gusts_kmh"):
        invalid = invalid | F.isnan(col) | (F.abs(F.col(col)) == float("inf"))
    invalid = invalid | ~F.col("relative_humidity_pct").between(0, 100)
    for col in ("precipitation_mm", "wind_speed_kmh", "wind_gusts_kmh"):
        invalid = invalid | (F.col(col) < 0)
    if selected.filter(invalid).limit(1).count():
        raise ValueError("meteo: qualité, grain ou provenance invalide")
    observed_zones = {r.zone_id for r in selected.select("zone_id").distinct().collect()}
    if observed_zones != zones:
        raise ValueError(f"Zones météo différentes du référentiel : absentes={sorted(zones-observed_zones)}, inconnues={sorted(observed_zones-zones)}")
    outside = (F.col("valid_time_utc") < F.lit("2021-01-01").cast("timestamp")) | (F.col("valid_time_utc") >= F.lit("2026-01-01").cast("timestamp"))
    if selected.filter(outside).limit(1).count():
        raise ValueError("meteo: observations hors période R2 2021–2025")
    period = selected.filter((F.col("valid_time_utc") >= F.lit("2021-01-01").cast("timestamp")) &
                             (F.col("valid_time_utc") < F.lit("2026-01-01").cast("timestamp")))
    grouped = (period.groupBy("zone_id", F.year("valid_time_utc").alias("year"))
               .agg(F.countDistinct("valid_time_utc").alias("hours"), F.min("valid_time_utc").alias("first"),
                    F.max("valid_time_utc").alias("last")))
    rows = grouped.orderBy("zone_id", "year").collect()
    print("meteo: couverture horaire UTC par zone et année", flush=True)
    for row in rows:
        print(row.asDict(), flush=True)
    found = {(r.zone_id, r.year): r.hours for r in rows}
    expected = {(z, year): (8784 if year == 2024 else 8760) for z in zones for year in range(2021, 2026)}
    failures = [(k, found.get(k, 0), v) for k, v in expected.items() if found.get(k, 0) != v]
    if failures:
        raise ValueError(f"Couverture R2 incomplète (zone, année, heures observées, attendues) : {failures}")
    summary = selected.agg(F.min("valid_time_utc").alias("min_utc"), F.max("valid_time_utc").alias("max_utc"),
                           F.min("fetched_at_utc").alias("first_fetch"), F.max("fetched_at_utc").alias("last_fetch")).first()
    print(f"meteo: plage et collecte={summary.asDict()}", flush=True)


def inspect_spatial(roads, buffers, bridge, zones):
    for name, df in (("roads", roads), ("buffers", buffers), ("bridge", bridge)):
        if df.filter(~F.col("quality_status").eqNullSafe(F.lit("valid")) | (F.col("geometry_crs") != "EPSG:4326")).limit(1).count():
            raise ValueError(f"{name}: qualité ou CRS invalide")
    for name, df in (("buffers", buffers), ("bridge", bridge)):
        radius = F.col("buffer_radius_km")
        if df.filter(F.isnan(radius) | (F.abs(radius) == float("inf")) | (radius <= 0)).limit(1).count():
            raise ValueError(f"{name}: rayon invalide")
    length, ratio = F.col("intersection_length_m"), F.col("coverage_ratio")
    if bridge.filter(F.isnan(length) | (F.abs(length) == float("inf")) | (length <= 0) |
                     F.isnan(ratio) | (ratio <= 0) | (ratio > 1)).limit(1).count():
        raise ValueError("bridge: longueur ou couverture invalide")
    for name, frame in (("roads", roads), ("bridge", bridge)):
        if frame.filter(~F.col("snapshot_sha256").rlike("^[a-f0-9]{64}$")).limit(1).count():
            raise ValueError(f"{name}: hash du snapshot invalide")
    if roads.filter(~F.col("geometry_sha256").rlike("^[a-f0-9]{64}$") |
                    (F.length(F.trim("source_url")) == 0) | (F.length(F.trim("license")) == 0)).limit(1).count():
        raise ValueError("roads: provenance ou hash géométrique invalide")
    if bridge.filter((F.length(F.trim("license")) == 0) | (F.length(F.trim("attribution")) == 0)).limit(1).count():
        raise ValueError("bridge: licence ou attribution absente")
    observed = {r.zone_id for r in buffers.select("zone_id").distinct().collect()}
    if observed != zones:
        raise ValueError(f"Zones buffers différentes du référentiel : absentes={sorted(zones-observed)}, inconnues={sorted(observed-zones)}")
    if bridge.join(roads.select("snapshot_sha256", "snapshot_date", "road_segment_id").distinct(),
                   ["snapshot_sha256", "snapshot_date", "road_segment_id"], "left_anti").limit(1).count():
        raise ValueError("bridge: segments absents du snapshot routier")
    if bridge.join(buffers.select("zone_id", "buffer_radius_km").distinct(),
                   ["zone_id", "buffer_radius_km"], "left_anti").limit(1).count():
        raise ValueError("bridge: zones/rayons absents des buffers")
    print("routes: snapshots et dates", flush=True)
    roads.groupBy("snapshot_sha256", "snapshot_date").count().show(truncate=False)
    print("pont: snapshots, rayons, zones et tronçons distincts", flush=True)
    bridge.groupBy("snapshot_sha256", "snapshot_date", "buffer_radius_km").agg(
        F.count("*").alias("links"), F.countDistinct("zone_id").alias("zones"),
        F.countDistinct("road_segment_id").alias("unique_segments")).show(truncate=False)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name, default in TABLES.items():
        p.add_argument(f"--{name}-path", default=default)
        p.add_argument(f"--{name}-version", type=int, help="Version Delta figée à lire")
    p.add_argument("--source-model", default=DEFAULT_MODEL)
    args = p.parse_args()
    if not args.source_model.strip():
        p.error("--source-model ne peut pas être vide")
    paths = {name: getattr(args, name + "_path") for name in TABLES}
    for name in TABLES:
        version = getattr(args, name + "_version")
        if version is not None and version < 0:
            p.error("Les versions Delta doivent être positives ou nulles")
    require_delta_logs(paths, storage.client())
    spark = get_spark("r37c-r2-readonly", {"spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "2", "spark.databricks.delta.snapshotPartitions": "2", "spark.ui.enabled": "false"})
    try:
        frames = {}
        for name, path in paths.items():
            version = getattr(args, name + "_version")
            if version is None:
                history = DeltaTable.forPath(spark, path).history(1).select("version").first()
                version = history.version
            # Épingler la version choisie évite une lecture changeante pendant l'audit.
            frames[name] = spark.read.format("delta").option("versionAsOf", version).load(path)
            print(f"{name}: {path}, version Delta={version}", flush=True)
            inspect_basic(name, frames[name])
        zones = {z.zone_id for z in load_zones()}
        inspect_meteo(frames["meteo"], args.source_model, zones)
        inspect_spatial(frames["roads"], frames["buffers"], frames["bridge"], zones)
        print("Contrôles R2/R3 terminés : OK", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
