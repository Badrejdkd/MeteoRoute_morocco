import argparse
import math
import json

from datetime import datetime, timezone
from uuid import uuid4

import geopandas as gpd
import shapely

from shapely.strtree import STRtree
from pyproj import Geod

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from delta.tables import DeltaTable

from common.spark_session import get_spark, table_exists
from common.zones import load_zones
from shapely.geometry import LineString, MultiLineString
JOB_NAME = "build_bridge_zone_road"

# Tables Silver sources
ROADS_TABLE = "s3a://silver/osm_roads"
BUFFERS_TABLE = "s3a://silver/zone_buffers"

# Table Gold destination
GOLD_TABLE = "s3a://gold/bridge_zone_road"

# Rapports de qualite
REPORT_ROOT = "s3a://gold/_reports/bridge_zone_road"

# Configuration geographique
TARGET_CRS = "EPSG:4326"
DEFAULT_BUFFER_RADIUS_KM = 10.0

GEOD = Geod(ellps="WGS84")

# Cle metier
BRIDGE_BUSINESS_KEY = [
    "zone_id",
    "road_segment_id",
    "snapshot_sha256",
    "buffer_radius_km"
]
MIN_INTERSECTION_LENGTH_M = 0.0

COVERAGE_RATIO_TOLERANCE = 1e-6
BRIDGE_SCHEMA = T.StructType([

    T.StructField("zone_id", T.StringType(), False),
    T.StructField("zone_name", T.StringType(), False),

    T.StructField("road_segment_id", T.StringType(), False),
    T.StructField("osm_id", T.StringType(), False),

    T.StructField("snapshot_date", T.DateType(), False),
    T.StructField("snapshot_sha256", T.StringType(), False),

    T.StructField("buffer_radius_km", T.DoubleType(), False),
    T.StructField("pilot", T.BooleanType(), False),

    T.StructField("fclass", T.StringType(), False),
    T.StructField("road_class_group", T.StringType(), False),

    T.StructField("road_name", T.StringType(), True),
    T.StructField("road_ref", T.StringType(), True),

    T.StructField("road_length_m", T.DoubleType(), False),
    T.StructField("intersection_length_m", T.DoubleType(), False),
    T.StructField("coverage_ratio", T.DoubleType(), False),

    T.StructField("intersection_wkb", T.BinaryType(), False),
    T.StructField("geometry_type", T.StringType(), False),
    T.StructField("geometry_crs", T.StringType(), False),

    T.StructField("quality_status", T.StringType(), False),

    T.StructField("license", T.StringType(), False),
    T.StructField("attribution", T.StringType(), False)

])
GOLD_COLUMNS = BRIDGE_SCHEMA.fieldNames() + [
    "gold_ingested_at_utc",
    "gold_job"
]
ROAD_INPUT_COLUMNS = [
    "road_segment_id",
    "osm_id",
    "snapshot_date",
    "snapshot_sha256",
    "fclass",
    "road_class_group",
    "name",
    "ref",
    "length_m",
    "geometry_wkb",
    "geometry_crs",
    "license",
    "attribution"
]
def read_roads(
    spark: SparkSession,
    table: str = ROADS_TABLE
) -> DataFrame:
    """Lire les routes depuis la couche Silver."""

    if not table_exists(spark, table, "delta"):
        raise FileNotFoundError(
            f"Table Silver OSM introuvable : {table}"
        )

    return spark.read.format("delta").load(table)
def select_latest_snapshot(
    roads: DataFrame
) -> DataFrame:
    """Selectionner le dernier snapshot OSM disponible."""

    latest_snapshot = (
        roads.select(
            "snapshot_date",
            "snapshot_sha256",
            "downloaded_at_utc"
        )
        .groupBy(
            "snapshot_date",
            "snapshot_sha256"
        )
        .agg(
            F.max("downloaded_at_utc").alias(
                "latest_download"
            )
        )
        .orderBy(
            F.col("snapshot_date").desc_nulls_last(),
            F.col("latest_download").desc_nulls_last(),
            F.col("snapshot_sha256").desc_nulls_last()
        )
        .first()
    )

    if latest_snapshot is None:
        raise ValueError("Aucun snapshot OSM disponible")

    print(
        f"Snapshot selectionne : "
        f"{latest_snapshot.snapshot_date}"
    )

    print(
        f"SHA256 : "
        f"{latest_snapshot.snapshot_sha256}"
    )

    return roads.filter(
        (F.col("snapshot_date") ==
         latest_snapshot.snapshot_date)
        &
        (F.col("snapshot_sha256") ==
         latest_snapshot.snapshot_sha256)
    )
def read_buffers(
    spark: SparkSession,
    table: str = BUFFERS_TABLE
) -> DataFrame:
    """Lire les buffers depuis la couche Silver."""

    if not table_exists(spark, table, "delta"):
        raise FileNotFoundError(
            f"Table Silver buffers introuvable : {table}"
        )

    return spark.read.format("delta").load(table)
def select_buffers(
    buffers: DataFrame,
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM,
    pilot_only: bool = False
) -> DataFrame:
    """Selectionner les buffers du rayon demande."""

    if not math.isfinite(radius_km) or radius_km <= 0:
        raise ValueError("Rayon invalide")

    selected = buffers.filter(
        F.col("buffer_radius_km") == radius_km
    )

    if pilot_only:
        selected = selected.filter(
            F.col("pilot") == True
        )

    if selected.count() == 0:
        raise ValueError(
            f"Aucun buffer disponible pour {radius_km} km"
        )

    return selected
def validate_roads(roads: DataFrame) -> dict:
    """Verifier les routes Silver avant la jointure."""

    invalid_condition = (
        F.col("road_segment_id").isNull()
        | F.col("osm_id").isNull()
        | F.col("snapshot_sha256").isNull()
        | F.col("geometry_wkb").isNull()
        | (F.length("geometry_wkb") == 0)
        | ~F.col("geometry_crs").eqNullSafe(TARGET_CRS)
        | ~F.col("quality_status").eqNullSafe("valid")
        | F.col("geometry_type").isNull()
        | ~F.col("geometry_type").isin(
            "LineString",
            "MultiLineString"
        )
        | F.col("length_m").isNull()
        | F.isnan("length_m")
        | (F.col("length_m") <= 0)
        | (F.col("length_m") == float("inf"))
    )

    stats = roads.agg(
        F.count("*").alias("total_roads"),

        F.countDistinct(
            "road_segment_id"
        ).alias("distinct_segments"),

        F.count(
            F.when(invalid_condition, 1)
        ).alias("invalid_roads"),

        F.countDistinct(
            "snapshot_sha256"
        ).alias("snapshot_count")

    ).first().asDict()

    stats["duplicate_segments"] = (
        stats["total_roads"]
        - stats["distinct_segments"]
    )

    stats["success"] = (
        stats["total_roads"] > 0
        and stats["invalid_roads"] == 0
        and stats["duplicate_segments"] == 0
        and stats["snapshot_count"] == 1
    )

    if not stats["success"]:
        raise ValueError(
            f"Validation des routes echouee : {stats}"
        )

    return stats
def validate_buffers(
    buffers: DataFrame,
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM,
    pilot_only: bool = False
) -> dict:
    """Verifier les buffers avant la jointure spatiale."""

    expected_zones = {
        zone.zone_id
        for zone in load_zones(
            pilot_only=pilot_only
        )
    }

    invalid_condition = (
        F.col("zone_id").isNull()
        | F.col("geometry_wkb").isNull()
        | (F.length("geometry_wkb") == 0)
        | ~F.col("geometry_crs").eqNullSafe(TARGET_CRS)
        | ~F.col("geometry_type").eqNullSafe("Polygon")
        | ~F.col("quality_status").eqNullSafe("valid")
        | ~F.col("buffer_radius_km").eqNullSafe(radius_km)
    )

    stats = buffers.agg(
        F.count("*").alias("total_buffers"),

        F.countDistinct(
            "zone_id"
        ).alias("distinct_zones"),

        F.count(
            F.when(invalid_condition, 1)
        ).alias("invalid_buffers")

    ).first().asDict()

    actual_zones = {
        row.zone_id
        for row in buffers.select("zone_id")
        .distinct()
        .collect()
        if row.zone_id is not None
    }

    stats["expected_zones"] = len(expected_zones)

    stats["missing_zones"] = sorted(
        expected_zones - actual_zones
    )

    stats["unexpected_zones"] = sorted(
        actual_zones - expected_zones
    )

    stats["duplicate_zones"] = (
        stats["total_buffers"]
        - stats["distinct_zones"]
    )

    stats["success"] = (
        stats["total_buffers"] == len(expected_zones)
        and stats["invalid_buffers"] == 0
        and stats["duplicate_zones"] == 0
        and not stats["missing_zones"]
        and not stats["unexpected_zones"]
    )

    if not stats["success"]:
        raise ValueError(
            f"Validation des buffers echouee : {stats}"
        )

    return stats
def collect_buffer_records(
    buffers: DataFrame
) -> list:
    """Collecter les petits buffers dans la memoire Python."""

    rows = buffers.select(
        "zone_id",
        "zone_name",
        "buffer_radius_km",
        "geometry_wkb",
        "geometry_crs",
        "pilot"
    ).orderBy("zone_id").collect()

    records = []

    for row in rows:
        record = row.asDict()

        record["geometry_wkb"] = bytes(
            record["geometry_wkb"]
        )

        records.append(record)

    if not records:
        raise ValueError(
            "Aucun buffer disponible pour l'index spatial"
        )

    return records
def build_spatial_index(
    buffer_records: list
) -> tuple:
    """Construire un index STRtree sur les buffers."""

    if not buffer_records:
        raise ValueError("Liste de buffers vide")

    geometries = []

    for record in buffer_records:

        if record["geometry_crs"] != TARGET_CRS:
            raise ValueError(
                f"CRS invalide : {record['zone_id']}"
            )

        geometry = shapely.from_wkb(
            record["geometry_wkb"]
        )

        if (
            geometry is None
            or geometry.is_empty
            or not geometry.is_valid
            or geometry.geom_type != "Polygon"
        ):
            raise ValueError(
                f"Buffer invalide : {record['zone_id']}"
            )

        geometries.append(geometry)

    tree = STRtree(geometries)

    return tree, geometries
def extract_linear_parts(geometry) -> list:
    """Extraire uniquement les parties lineaires."""

    if geometry is None or geometry.is_empty:
        return []

    if geometry.geom_type == "LineString":

        if geometry.length > 0:
            return [geometry]

        return []

    if geometry.geom_type in (
        "MultiLineString",
        "GeometryCollection"
    ):
        parts = []

        for part in geometry.geoms:
            parts.extend(
                extract_linear_parts(part)
            )

        return parts

    return []
def compute_intersection(
    road_geometry,
    buffer_geometry
):
    """Calculer la portion routiere dans un buffer."""

    if road_geometry is None or road_geometry.is_empty:
        return None

    if buffer_geometry is None or buffer_geometry.is_empty:
        return None

    if not road_geometry.is_valid:
        raise ValueError("Geometrie routiere invalide")

    if not buffer_geometry.is_valid:
        raise ValueError("Geometrie buffer invalide")

    if road_geometry.geom_type not in (
        "LineString",
        "MultiLineString"
    ):
        raise ValueError("Type de route invalide")

    intersection = road_geometry.intersection(
        buffer_geometry
    )

    linear_parts = extract_linear_parts(
        intersection
    )

    if not linear_parts:
        return None

    if len(linear_parts) == 1:
        return linear_parts[0]

    return MultiLineString(linear_parts)
def compute_geodesic_length(geometry) -> float:
    """Calculer la longueur geodesique en metres."""

    if geometry is None or geometry.is_empty:
        return 0.0

    linear_parts = extract_linear_parts(geometry)

    if not linear_parts:
        return 0.0

    length_m = sum(
        GEOD.geometry_length(part)
        for part in linear_parts
    )

    if not math.isfinite(length_m) or length_m < 0:
        raise ValueError(
            "Longueur geodesique invalide"
        )

    return float(length_m)
def compute_coverage_ratio(
    road_length_m: float,
    intersection_length_m: float
) -> float:
    """Calculer la proportion routiere couverte."""

    if (
        not math.isfinite(road_length_m)
        or road_length_m <= 0
    ):
        raise ValueError(
            "Longueur totale de route invalide"
        )

    if (
        not math.isfinite(intersection_length_m)
        or intersection_length_m < 0
    ):
        raise ValueError(
            "Longueur intersection invalide"
        )

    ratio = intersection_length_m / road_length_m

    if ratio > 1.0 + COVERAGE_RATIO_TOLERANCE:
        raise ValueError(
            f"Ratio de couverture invalide : {ratio}"
        )

    return min(ratio, 1.0)
def compute_intersection_metrics(
    road_geometry,
    intersection_geometry
) -> dict:
    """Calculer les indicateurs de couverture routiere."""

    road_length_m = compute_geodesic_length(
        road_geometry
    )

    intersection_length_m = compute_geodesic_length(
        intersection_geometry
    )

    coverage_ratio = compute_coverage_ratio(
        road_length_m,
        intersection_length_m
    )

    return {
        "road_length_m": road_length_m,
        "intersection_length_m": intersection_length_m,
        "coverage_ratio": coverage_ratio
    }
def decode_road_geometry(road: dict):
    """Decoder et verifier la geometrie d'une route."""

    geometry = shapely.from_wkb(
        bytes(road["geometry_wkb"])
    )

    if (
        geometry is None
        or geometry.is_empty
        or not geometry.is_valid
        or geometry.geom_type not in (
            "LineString",
            "MultiLineString"
        )
    ):
        raise ValueError(
            f"Geometrie routiere invalide : "
            f"{road['road_segment_id']}"
        )

    return geometry
def build_association(
    road: dict,
    buffer_record: dict,
    road_geometry,
    buffer_geometry
):
    """Construire une association entre une route et une zone."""

    intersection = compute_intersection(
        road_geometry,
        buffer_geometry
    )

    if intersection is None:
        return None

    metrics = compute_intersection_metrics(
        road_geometry,
        intersection
    )

    if (
        metrics["intersection_length_m"]
        <= MIN_INTERSECTION_LENGTH_M
    ):
        return None

    return {
        "zone_id": buffer_record["zone_id"],
        "zone_name": buffer_record["zone_name"],

        "road_segment_id": road["road_segment_id"],
        "osm_id": road["osm_id"],

        "snapshot_date": road["snapshot_date"],
        "snapshot_sha256": road["snapshot_sha256"],

        "buffer_radius_km": buffer_record["buffer_radius_km"],
        "pilot": buffer_record["pilot"],

        "fclass": road["fclass"],
        "road_class_group": road["road_class_group"],

        "road_name": road["name"],
        "road_ref": road["ref"],

        "road_length_m": metrics["road_length_m"],

        "intersection_length_m": (
            metrics["intersection_length_m"]
        ),

        "coverage_ratio": metrics["coverage_ratio"],

        "intersection_wkb": shapely.to_wkb(intersection),

        "geometry_type": intersection.geom_type,
        "geometry_crs": TARGET_CRS,

        "quality_status": "valid",

        "license": road["license"],
        "attribution": road["attribution"]
    }
def process_road(
    road: dict,
    tree: STRtree,
    buffer_records: list,
    buffer_geometries: list
) -> list:
    """Identifier toutes les associations d'une route."""

    road_geometry = decode_road_geometry(road)

    candidate_indices = tree.query(
        road_geometry,
        predicate="intersects"
    )

    associations = []

    for index in candidate_indices:

        association = build_association(
            road=road,
            buffer_record=buffer_records[index],
            road_geometry=road_geometry,
            buffer_geometry=buffer_geometries[index]
        )

        if association is not None:
            associations.append(association)

    return associations
def process_partition(
    rows,
    buffer_records: list
):
    """Traiter les routes d'une partition Spark."""

    tree, buffer_geometries = build_spatial_index(
        buffer_records
    )

    for row in rows:

        road = row.asDict()

        associations = process_road(
            road,
            tree,
            buffer_records,
            buffer_geometries
        )

        for association in associations:
            yield association
def build_bridge_dataframe(
    spark: SparkSession,
    roads: DataFrame,
    buffer_records: list
) -> DataFrame:
    """Construire les associations avec Spark."""

    broadcast_buffers = (
        spark.sparkContext.broadcast(
            buffer_records
        )
    )

    selected_roads = roads.select(
        *ROAD_INPUT_COLUMNS
    )

    def partition_mapper(rows):

        from spatial.build_bridge_zone_road import (
            process_partition
        )

        return process_partition(
            rows,
            broadcast_buffers.value
        )

    associations_rdd = (
        selected_roads.rdd.mapPartitions(
            partition_mapper
        )
    )

    bridge = spark.createDataFrame(
        associations_rdd,
        schema=BRIDGE_SCHEMA
    )

    bridge = (
        bridge
        .withColumn(
            "gold_ingested_at_utc",
            F.current_timestamp()
        )
        .withColumn(
            "gold_job",
            F.lit(JOB_NAME)
        )
        .select(*GOLD_COLUMNS)
    )

    return bridge
def validate_bridge(
    bridge: DataFrame,
    buffer_records: list
) -> dict:
    """Verifier la qualite globale des associations Gold."""

    required_columns = [
        field.name
        for field in BRIDGE_SCHEMA.fields
        if not field.nullable
    ] + [
        "gold_ingested_at_utc",
        "gold_job"
    ]

    missing_columns = [
        col for col in GOLD_COLUMNS
        if col not in bridge.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Colonnes Gold manquantes : {missing_columns}"
        )

    null_condition = F.lit(False)

    for col in required_columns:
        null_condition = (
            null_condition | F.col(col).isNull()
        )

    numeric_condition = F.lit(False)

    for col in [
        "road_length_m",
        "intersection_length_m",
        "coverage_ratio"
    ]:
        numeric_condition = (
            numeric_condition
            | F.col(col).isNull()
            | F.isnan(F.col(col))
            | (F.abs(F.col(col)) == float("inf"))
        )

    invalid_metrics = (
        numeric_condition
        | (F.col("road_length_m") <= 0)
        | (F.col("intersection_length_m") <= 0)
        | (F.col("coverage_ratio") <= 0)
        | (F.col("coverage_ratio") > 1)
        | (
            F.col("intersection_length_m")
            > F.col("road_length_m")
            * (1 + COVERAGE_RATIO_TOLERANCE)
        )
    )

    invalid_ratio = (
        F.abs(
            F.col("coverage_ratio")
            - (
                F.col("intersection_length_m")
                / F.col("road_length_m")
            )
        ) > COVERAGE_RATIO_TOLERANCE
    )

    invalid_geometry = (
        F.col("intersection_wkb").isNull()
        | (F.length("intersection_wkb") == 0)
        | ~F.col("geometry_crs").eqNullSafe(TARGET_CRS)
        | F.col("geometry_type").isNull()
        | ~F.col("geometry_type").isin(
            "LineString",
            "MultiLineString"
        )
    )

    invalid_quality = (
        ~F.col("quality_status").eqNullSafe("valid")
    )

    stats = bridge.agg(
        F.count("*").alias("total_associations"),

        F.countDistinct(
            "road_segment_id"
        ).alias("distinct_roads"),

        F.countDistinct(
            *BRIDGE_BUSINESS_KEY
        ).alias("distinct_keys"),

        F.countDistinct(
            "zone_id"
        ).alias("distinct_zones"),

        F.countDistinct(
            "snapshot_sha256"
        ).alias("snapshot_count"),

        F.count(
            F.when(null_condition, 1)
        ).alias("null_required_rows"),

        F.count(
            F.when(invalid_metrics, 1)
        ).alias("invalid_metrics"),

        F.count(
            F.when(invalid_ratio, 1)
        ).alias("inconsistent_ratios"),

        F.count(
            F.when(invalid_geometry, 1)
        ).alias("invalid_geometry_metadata"),

        F.count(
            F.when(invalid_quality, 1)
        ).alias("invalid_quality_status")

    ).first().asDict()

    stats["duplicate_keys"] = (
        stats["total_associations"]
        - stats["distinct_keys"]
    )

    expected_zones = {
        record["zone_id"]
        for record in buffer_records
    }

    actual_zones = {
        row["zone_id"]
        for row in bridge.select(
            "zone_id"
        ).distinct().collect()
    }

    stats["expected_zones"] = len(expected_zones)

    stats["missing_zones"] = sorted(
        expected_zones - actual_zones
    )

    stats["unexpected_zones"] = sorted(
        actual_zones - expected_zones
    )

    stats["success"] = (
        stats["total_associations"] > 0
        and stats["snapshot_count"] == 1
        and stats["duplicate_keys"] == 0
        and stats["null_required_rows"] == 0
        and stats["invalid_metrics"] == 0
        and stats["inconsistent_ratios"] == 0
        and stats["invalid_geometry_metadata"] == 0
        and stats["invalid_quality_status"] == 0
        and not stats["missing_zones"]
        and not stats["unexpected_zones"]
    )

    return stats
def write_gold(
    spark: SparkSession,
    bridge: DataFrame,
    table: str = GOLD_TABLE,
    merge_scopes: list | None = None
) -> int:
    """Publier les associations dans Delta Lake."""

    row_count = bridge.count()

    if row_count == 0:
        raise ValueError(
            "Impossible de publier une table Gold vide"
        )

    duplicate_count = (
        bridge
        .groupBy(*BRIDGE_BUSINESS_KEY)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_count > 0:
        raise ValueError(
            f"Cles Gold dupliquees : {duplicate_count}"
        )

    source_scopes = [
        row.asDict()
        for row in bridge.select(
            "snapshot_sha256", "buffer_radius_km", "zone_id"
        ).distinct().collect()
    ]

    scopes = source_scopes if merge_scopes is None else merge_scopes

    if not scopes:
        raise ValueError("Perimetre de publication vide")

    def scope_key(scope):
        snapshot = scope["snapshot_sha256"]
        radius = scope["buffer_radius_km"]
        zone = scope["zone_id"]
        if not snapshot or not zone or not math.isfinite(radius) or radius <= 0:
            raise ValueError("Perimetre de publication invalide")
        return snapshot, radius, zone

    scope_keys = {scope_key(scope) for scope in scopes}
    source_keys = {scope_key(scope) for scope in source_scopes}

    if len(scope_keys) != len(scopes):
        raise ValueError("Perimetres de publication dupliques")

    if not source_keys.issubset(scope_keys):
        raise ValueError("Associations hors perimetre de publication")

    if not table_exists(spark, table, "delta"):

        (
            bridge.write
            .format("delta")
            .mode("errorifexists")
            .save(table)
        )

        print(f"Table Gold creee : {table}")

        return row_count

    delta_table = DeltaTable.forPath(
        spark,
        table
    )

    merge_condition = " AND ".join(
        f"target.{col} = source.{col}"
        for col in BRIDGE_BUSINESS_KEY
    )

    compare_columns = [
        col for col in GOLD_COLUMNS
        if col not in BRIDGE_BUSINESS_KEY
        and col not in [
            "gold_ingested_at_utc",
            "gold_job"
        ]
    ]

    update_condition = " OR ".join(
        f"NOT (target.{col} <=> source.{col})"
        for col in compare_columns
    )

    delete_condition = F.lit(False)

    for scope in scopes:

        scope_condition = (
            (
                F.col("target.snapshot_sha256")
                == F.lit(scope["snapshot_sha256"])
            )
            & (
                F.col("target.buffer_radius_km")
                == F.lit(scope["buffer_radius_km"])
            )
            & (
                F.col("target.zone_id")
                == F.lit(scope["zone_id"])
            )
        )

        delete_condition = (
            delete_condition | scope_condition
        )

    (
        delta_table.alias("target")
        .merge(
            bridge.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll(
            condition=update_condition
        )
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(
            condition=delete_condition
        )
        .execute()
    )

    print(f"MERGE Gold termine : {table}")

    return row_count

def validate_referential_integrity(
    bridge: DataFrame,
    roads: DataFrame,
    buffers: DataFrame
) -> dict:
    """Verifier les references Gold vers Silver."""

    road_keys = [
        "road_segment_id",
        "snapshot_sha256"
    ]

    buffer_keys = [
        "zone_id",
        "buffer_radius_km"
    ]

    orphan_roads = (
        bridge.select(*road_keys)
        .distinct()
        .join(
            roads.select(*road_keys).distinct(),
            on=road_keys,
            how="left_anti"
        )
        .count()
    )

    orphan_zones = (
        bridge.select(*buffer_keys)
        .distinct()
        .join(
            buffers.select(*buffer_keys).distinct(),
            on=buffer_keys,
            how="left_anti"
        )
        .count()
    )

    return {
        "orphan_roads": orphan_roads,
        "orphan_zones": orphan_zones,
        "success": (
            orphan_roads == 0
            and orphan_zones == 0
        )
    }
def compute_bridge_statistics(
    bridge: DataFrame
) -> dict:
    """Calculer les statistiques des associations Gold."""

    global_stats = bridge.agg(

        F.count("*").alias(
            "total_associations"
        ),

        F.countDistinct(
            "road_segment_id"
        ).alias("distinct_roads"),

        F.countDistinct(
            "zone_id"
        ).alias("distinct_zones"),

        F.sum(
            "intersection_length_m"
        ).alias("total_intersection_m"),

        F.min(
            "intersection_length_m"
        ).alias("min_intersection_m"),

        F.max(
            "intersection_length_m"
        ).alias("max_intersection_m"),

        F.min(
            "coverage_ratio"
        ).alias("min_coverage_ratio"),

        F.max(
            "coverage_ratio"
        ).alias("max_coverage_ratio"),

        F.avg(
            "coverage_ratio"
        ).alias("avg_coverage_ratio"),

        F.count(
            F.when(
                F.col("coverage_ratio") == 1.0,
                1
            )
        ).alias("full_coverage"),

        F.count(
            F.when(
                F.col("coverage_ratio") < 1.0,
                1
            )
        ).alias("partial_coverage")

    ).first().asDict()

    global_stats["total_intersection_km"] = (
        global_stats["total_intersection_m"] / 1000
        if global_stats["total_intersection_m"] is not None
        else 0.0
    )

    zone_stats = (
        bridge.groupBy(
            "zone_id",
            "zone_name"
        )
        .agg(
            F.count("*").alias("associations"),

            F.countDistinct(
                "road_segment_id"
            ).alias("distinct_roads"),

            F.round(
                F.sum("intersection_length_m") / 1000,
                3
            ).alias("covered_km"),

            F.avg(
                "coverage_ratio"
            ).alias("avg_coverage_ratio")
        )
        .orderBy(F.desc("associations"))
        .collect()
    )

    class_stats = (
        bridge.groupBy(
            "road_class_group"
        )
        .agg(
            F.count("*").alias("associations"),

            F.round(
                F.sum("intersection_length_m") / 1000,
                3
            ).alias("covered_km")
        )
        .orderBy(F.desc("associations"))
        .collect()
    )

    geometry_stats = (
        bridge.groupBy(
            "geometry_type"
        )
        .count()
        .orderBy("geometry_type")
        .collect()
    )

    return {
        "global": global_stats,

        "by_zone": [
            row.asDict()
            for row in zone_stats
        ],

        "by_road_class": [
            row.asDict()
            for row in class_stats
        ],

        "by_geometry_type": [
            row.asDict()
            for row in geometry_stats
        ]
    }
def build_merge_scopes(
    roads: DataFrame,
    buffer_records: list
) -> list:
    """Construire le perimetre explicite de publication Gold."""

    snapshots = (
        roads.select("snapshot_sha256")
        .distinct()
        .collect()
    )

    if len(snapshots) != 1:
        raise ValueError(
            "Un seul snapshot OSM est attendu"
        )

    snapshot_sha256 = snapshots[0]["snapshot_sha256"]

    if not snapshot_sha256:
        raise ValueError("Snapshot OSM invalide")

    if not buffer_records:
        raise ValueError("Aucun buffer selectionne")

    scopes = []

    for record in buffer_records:

        scopes.append({
            "snapshot_sha256": snapshot_sha256,
            "buffer_radius_km": float(
                record["buffer_radius_km"]
            ),
            "zone_id": record["zone_id"]
        })

    scope_keys = {
        (
            scope["snapshot_sha256"],
            scope["buffer_radius_km"],
            scope["zone_id"]
        )
        for scope in scopes
    }

    if len(scope_keys) != len(scopes):
        raise ValueError(
            "Perimetres de publication dupliques"
        )

    return scopes
def save_quality_report(
    spark: SparkSession,
    report: dict,
    report_root: str = REPORT_ROOT
) -> str:
    """Enregistrer le rapport de qualite Gold dans MinIO."""

    generated_at = datetime.now(timezone.utc)

    timestamp = generated_at.strftime(
        "%Y%m%dT%H%M%SZ"
    )

    report_id = uuid4().hex[:8]

    report_path = (
        f"{report_root.rstrip('/')}/"
        f"quality_{timestamp}_{report_id}.json"
    )

    payload = {
        **report,
        "job_name": JOB_NAME,
        "generated_at_utc": generated_at.isoformat()
    }

    content = json.dumps(
        payload,
        indent=4,
        ensure_ascii=False,
        default=str,
        allow_nan=False
    )

    jvm = spark._jvm

    hadoop_conf = (
        spark.sparkContext
        ._jsc.hadoopConfiguration()
    )

    path = jvm.org.apache.hadoop.fs.Path(
        report_path
    )

    filesystem = path.getFileSystem(
        hadoop_conf
    )

    filesystem.mkdirs(path.getParent())

    stream = filesystem.create(path, False)

    try:
        stream.write(
            bytearray(content.encode("utf-8"))
        )
    finally:
        stream.close()

    print(
        f"Rapport de qualite enregistre : "
        f"{report_path}"
    )

    return report_path
def run(
    spark: SparkSession,
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM,
    pilot_only: bool = False,
    roads_table: str = ROADS_TABLE,
    buffers_table: str = BUFFERS_TABLE,
    gold_table: str = GOLD_TABLE,
    report_root: str = REPORT_ROOT
) -> dict:
    """Executer le pipeline complet Silver vers Gold."""

    from pyspark import StorageLevel

    started_at = datetime.now(timezone.utc)

    roads = None
    bridge = None

    report = {
        "status": "running",
        "execution_mode": "pipeline",
        "started_at_utc": started_at.isoformat(),

        "source_tables": {
            "roads": roads_table,
            "buffers": buffers_table
        },

        "gold_table": gold_table,
        "buffer_radius_km": radius_km,
        "pilot_only": pilot_only,
        "business_key": BRIDGE_BUSINESS_KEY,
        "quality_success": False,
        "quality": {},
        "statistics": {},
        "merge_scopes": [],
        "publication_success": False
    }

    try:

        print("\n[1/8] Lecture des sources Silver")

        roads = select_latest_snapshot(
            read_roads(spark, roads_table)
        ).persist(StorageLevel.MEMORY_AND_DISK)

        buffers = select_buffers(
            read_buffers(spark, buffers_table),
            radius_km=radius_km,
            pilot_only=pilot_only
        )

        print("\n[2/8] Validation des sources")

        report["quality"]["roads"] = validate_roads(
            roads
        )

        report["quality"]["buffers"] = validate_buffers(
            buffers,
            radius_km=radius_km,
            pilot_only=pilot_only
        )

        print("\n[3/8] Preparation des buffers")

        buffer_records = collect_buffer_records(
            buffers
        )

        merge_scopes = build_merge_scopes(
            roads,
            buffer_records
        )

        report["merge_scopes"] = merge_scopes

        print("\n[4/8] Jointure spatiale distribuee")

        bridge = build_bridge_dataframe(
            spark,
            roads,
            buffer_records
        ).persist(StorageLevel.MEMORY_AND_DISK)

        association_count = bridge.count()

        print(
            f"Associations generees : "
            f"{association_count}"
        )

        print("\n[5/8] Validation des associations")

        report["quality"]["bridge"] = validate_bridge(
            bridge,
            buffer_records
        )

        report["quality"]["referential_integrity"] = (
            validate_referential_integrity(
                bridge,
                roads,
                buffers
            )
        )

        report["quality_success"] = all(
            result["success"]
            for result in report["quality"].values()
        )

        if not report["quality_success"]:
            raise ValueError(
                "Validation Gold echouee. "
                "Publication bloquee."
            )

        print("\n[6/8] Calcul des statistiques")

        report["statistics"] = (
            compute_bridge_statistics(bridge)
        )

        roads.unpersist()
        roads = None

        print("\n[7/8] Publication Delta Lake")

        processed_rows = write_gold(
            spark,
            bridge,
            table=gold_table,
            merge_scopes=merge_scopes
        )

        report["publication_success"] = True
        report["processed_rows"] = processed_rows

        report["status"] = "success"

        print("\n[8/8] Rapport de qualite")

        finished_at = datetime.now(timezone.utc)

        report["finished_at_utc"] = (
            finished_at.isoformat()
        )

        report["duration_seconds"] = (
            finished_at - started_at
        ).total_seconds()

        report_path = save_quality_report(
            spark,
            report,
            report_root=report_root
        )

        report["report_path"] = report_path

        print("\nPipeline Gold termine avec succes")

        return report

    except Exception as exc:

        report["status"] = "failed"

        report["error"] = {
            "type": type(exc).__name__,
            "message": str(exc)
        }

        finished_at = datetime.now(timezone.utc)

        report["finished_at_utc"] = (
            finished_at.isoformat()
        )

        report["duration_seconds"] = (
            finished_at - started_at
        ).total_seconds()

        try:
            save_quality_report(
                spark,
                report,
                report_root=report_root
            )
        except Exception as report_error:
            print(
                f"Impossible d'enregistrer le rapport : "
                f"{report_error}"
            )

        raise

    finally:

        if bridge is not None:
            bridge.unpersist()

        if roads is not None:
            roads.unpersist()
def main():
    """Point d'entree du pipeline Gold."""

    parser = argparse.ArgumentParser(
        description=(
            "Construction de la table Gold "
            "bridge_zone_road"
        )
    )

    parser.add_argument(
        "--radius-km",
        type=float,
        default=DEFAULT_BUFFER_RADIUS_KM
    )

    parser.add_argument(
        "--pilot-only",
        action="store_true"
    )

    parser.add_argument(
        "--roads-table",
        default=ROADS_TABLE
    )

    parser.add_argument(
        "--buffers-table",
        default=BUFFERS_TABLE
    )

    parser.add_argument(
        "--gold-table",
        default=GOLD_TABLE
    )

    parser.add_argument(
        "--report-root",
        default=REPORT_ROOT
    )

    args = parser.parse_args()

    spark = get_spark(JOB_NAME)

    try:

        report = run(
            spark=spark,
            radius_km=args.radius_km,
            pilot_only=args.pilot_only,
            roads_table=args.roads_table,
            buffers_table=args.buffers_table,
            gold_table=args.gold_table,
            report_root=args.report_root
        )

        print(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                default=str
            )
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
