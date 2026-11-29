"""
Pipeline batch Bronze -> Silver pour les données routières OSM.

Responsabilités :
- Lecture des données routières Bronze.
- Sélection des catégories routières pertinentes.
- Validation et normalisation des géométries.
- Normalisation du système de coordonnées.
- Calcul des longueurs des segments routiers.
- Déduplication et contrôle qualité.
- Mise en quarantaine des données invalides.
- Publication dans Delta Lake.

Input:
    s3a://bronze/osm_roads_raw

Output:
    s3a://silver/osm_roads

Quarantine:
    s3a://quarantine/osm_roads
"""

from __future__ import annotations

import argparse
import json
import math
import sys

from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from delta.tables import DeltaTable

import shapely
from shapely.ops import transform

from pyproj import CRS, Geod, Transformer

from common.spark_session import (
    get_spark,
    table_exists,
    table_format,
)

from quality.quarantine import write_quarantine
from quality.osm_expectations import validate_osm_dataframe
from pyspark import StorageLevel
# =====================================================
# Configuration
# =====================================================

JOB_NAME = "osm_roads_to_silver"

BRONZE_TABLE = "s3a://bronze/osm_roads_raw"

SILVER_TABLE = "s3a://silver/osm_roads"

QUARANTINE_TABLE = "s3a://quarantine/osm_roads"
QUARANTINE_METADATA_TABLE = f"{QUARANTINE_TABLE}/metadata"
QUARANTINE_GEOMETRY_TABLE = f"{QUARANTINE_TABLE}/geometry"

REPORT_ROOT = "s3a://silver/_reports/osm_roads"

TARGET_CRS = "EPSG:4326"
# =====================================================
# Catégories routières retenues
# =====================================================

ALLOWED_ROAD_CLASSES = (
    "motorway",
    "motorway_link",
    "trunk",
    "trunk_link",
    "primary",
    "primary_link",
    "secondary",
    "secondary_link",
    "tertiary",
    "tertiary_link",
    "residential",
    "unclassified",
    "living_street",
)


ROAD_CLASS_GROUPS = {
    "motorway": "motorway",
    "motorway_link": "motorway",
    "trunk": "trunk",
    "trunk_link": "trunk",
    "primary": "primary",
    "primary_link": "primary",
    "secondary": "secondary",
    "secondary_link": "secondary",
    "tertiary": "tertiary",
    "tertiary_link": "tertiary",
    "residential": "local",
    "unclassified": "local",
    "living_street": "local",
}
# =====================================================
# Lecture des données Bronze
# =====================================================

def read_bronze(
    spark: SparkSession,
    table: str = BRONZE_TABLE
) -> DataFrame:
    """Charge les données routières depuis Bronze."""

    return (
        spark.read
        .format(table_format())
        .load(table)
    )
# =====================================================
# Filtrage des catégories routières
# =====================================================

def filter_road_classes(
    bronze: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Sépare les routes candidates des catégories hors périmètre."""

    missing_class = (
        F.col("fclass").isNull()
        | (F.trim(F.col("fclass")) == "")
    )

    allowed_condition = F.coalesce(
        F.col("fclass").isin(*ALLOWED_ROAD_CLASSES),
        F.lit(False)
    )

    candidate_condition = missing_class | allowed_condition

    selected = bronze.filter(candidate_condition)
    excluded = bronze.filter(~candidate_condition)

    return selected, excluded


def add_road_class_group(
    roads: DataFrame
) -> DataFrame:
    """Associe chaque catégorie OSM à une famille routière."""

    mapping = F.create_map(
        *[
            F.lit(value)
            for item in ROAD_CLASS_GROUPS.items()
            for value in item
        ]
    )

    return roads.withColumn(
        "road_class_group",
        F.element_at(mapping, F.col("fclass"))
    )
# =====================================================
# Clé métier et métadonnées obligatoires
# =====================================================

BUSINESS_KEY = [
    "snapshot_sha256",
    "osm_id",
    "geometry_sha256",
]

REQUIRED_METADATA_COLUMNS = [
    "osm_id",
    "snapshot_date",
    "snapshot_sha256",
    "fclass",
    "geometry_wkb",
    "geometry_crs",
    "source_url",
    "license",
]
# =====================================================
# Validation des métadonnées
# =====================================================

def validate_metadata(roads: DataFrame) -> DataFrame:
    """Identifie les routes dont les métadonnées sont invalides."""

    missing_metadata = F.lit(False)

    for column in REQUIRED_METADATA_COLUMNS:
        missing_metadata = (
            missing_metadata | F.col(column).isNull()
        )

    empty_metadata = F.lit(False)

    for column in [
        "osm_id",
        "snapshot_sha256",
        "fclass",
        "geometry_crs",
        "source_url",
        "license",
    ]:
        empty_metadata = (
            empty_metadata
            | (F.trim(F.col(column)) == "")
        )

    invalid_snapshot_hash = ~F.col(
        "snapshot_sha256"
    ).rlike("^[a-fA-F0-9]{64}$")

    invalid_osm_id = ~F.col(
        "osm_id"
    ).rlike("^[1-9][0-9]*$")

    return roads.withColumn(
        "rejection_reason",
        F.when(
            missing_metadata,
            F.lit("MISSING_METADATA")
        ).when(
            empty_metadata,
            F.lit("EMPTY_METADATA")
        ).when(
            invalid_snapshot_hash,
            F.lit("INVALID_SNAPSHOT_HASH")
        ).when(
            invalid_osm_id,
            F.lit("INVALID_OSM_ID")
        ).when(
            F.length(F.col("geometry_wkb")) == 0,
            F.lit("EMPTY_WKB")
        ).otherwise(
            F.lit(None).cast("string")
        )
    )


# =====================================================
# Identification des segments routiers
# =====================================================

def add_road_identifiers(roads: DataFrame) -> DataFrame:
    """Génère les identifiants déterministes des segments."""

    return (
        roads
        .withColumn(
            "geometry_sha256",
            F.sha2(F.col("geometry_wkb"), 256)
        )
        .withColumn(
            "road_segment_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("osm_id"),
                    F.col("geometry_sha256")
                ),
                256
            )
        )
    )
def split_valid_metadata(
    roads: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Sépare les métadonnées valides des métadonnées rejetées."""

    valid = roads.filter(
        F.col("rejection_reason").isNull()
    )

    rejected = roads.filter(
        F.col("rejection_reason").isNotNull()
    )

    return valid, rejected
# =====================================================
# Validation et normalisation géométrique
# =====================================================

GEOMETRY_RESULT_SCHEMA = T.StructType([
    T.StructField(
        "normalized_wkb", T.BinaryType(), True
    ),
    T.StructField(
        "geometry_type", T.StringType(), True
    ),
    T.StructField(
        "normalized_crs", T.StringType(), True
    ),
    T.StructField(
        "length_m", T.DoubleType(), True
    ),
    T.StructField(
        "min_lon", T.DoubleType(), True
    ),
    T.StructField(
        "min_lat", T.DoubleType(), True
    ),
    T.StructField(
        "max_lon", T.DoubleType(), True
    ),
    T.StructField(
        "max_lat", T.DoubleType(), True
    ),
    T.StructField(
        "geometry_rejection_reason", T.StringType(), True
    ),
])
# Cache local à chaque worker Python (sans décorateur lru_cache).
_CRS_TRANSFORMER_CACHE = {}


def get_crs_transformer(source_crs_text: str):
    """Prépare et réutilise les transformations de CRS."""
    if source_crs_text in _CRS_TRANSFORMER_CACHE:
        return _CRS_TRANSFORMER_CACHE[source_crs_text]

    source = CRS.from_user_input(source_crs_text)
    target = CRS.from_epsg(4326)

    if source.equals(target, ignore_axis_order=True):
        transformer = None
    else:
        transformer = Transformer.from_crs(
            source, target, always_xy=True
        )

    if len(_CRS_TRANSFORMER_CACHE) >= 32:
        _CRS_TRANSFORMER_CACHE.clear()

    _CRS_TRANSFORMER_CACHE[source_crs_text] = transformer
    return transformer


GEOD = Geod(ellps="WGS84")
def inspect_geometry(
    geometry_wkb,
    geometry_crs
):
    """Valide, normalise et mesure une géométrie routière."""

    def reject(reason):
        return (
            None, None, None, None,
            None, None, None, None,
            reason
        )

    # 1. Vérification du WKB
    if geometry_wkb is None:
        return reject("MISSING_GEOMETRY")

    try:
        geometry = shapely.from_wkb(
            bytes(geometry_wkb)
        )
    except Exception:
        return reject("INVALID_WKB")

    # 2. Vérification du contenu
    if geometry.is_empty:
        return reject("EMPTY_GEOMETRY")

    if geometry.geom_type not in (
        "LineString",
        "MultiLineString"
    ):
        return reject("INVALID_GEOMETRY_TYPE")

    if not geometry.is_valid:
        return reject("INVALID_GEOMETRY")

    # 3. Normalisation du CRS
    if not geometry_crs:
        return reject("MISSING_CRS")

    try:
        transformer = get_crs_transformer(
            geometry_crs
        )

        if transformer is not None:
            geometry = transform(
                transformer.transform,
                geometry
            )

        geometry = shapely.force_2d(geometry)

    except Exception:
        return reject("CRS_TRANSFORMATION_ERROR")

    # 4. Validation après transformation
    if geometry.is_empty or not geometry.is_valid:
        return reject("INVALID_NORMALIZED_GEOMETRY")

    # 5. Vérification des coordonnées
    min_lon, min_lat, max_lon, max_lat = (
        geometry.bounds
    )

    if not all(
        math.isfinite(value)
        for value in geometry.bounds
    ):
        return reject("INVALID_COORDINATES")

    if not (
        -180 <= min_lon <= max_lon <= 180
        and -90 <= min_lat <= max_lat <= 90
    ):
        return reject("COORDINATES_OUT_OF_RANGE")

    # 6. Calcul de la longueur en mètres
    try:
        length_m = float(
            GEOD.geometry_length(geometry)
        )
    except Exception:
        return reject("LENGTH_CALCULATION_ERROR")

    if not math.isfinite(length_m) or length_m <= 0:
        return reject("INVALID_LENGTH")

    # 7. Résultat valide
    return (
        shapely.to_wkb(geometry),
        geometry.geom_type,
        TARGET_CRS,
        length_m,
        float(min_lon),
        float(min_lat),
        float(max_lon),
        float(max_lat),
        None
    )
# =====================================================
# Traitement géospatial distribué avec Spark
# =====================================================

def validate_geometries(roads: DataFrame) -> DataFrame:
    """Applique les contrôles géospatiaux avec une UDF Spark."""

    # Import par nom de module pour la désérialisation dans les workers.
    from processing.batch.osm_roads_to_silver import inspect_geometry as worker_inspect_geometry

    geometry_udf = F.udf(
        worker_inspect_geometry,
        GEOMETRY_RESULT_SCHEMA
    )

    inspected = roads.withColumn(
        "geometry_result",
        geometry_udf(
            F.col("geometry_wkb"),
            F.col("geometry_crs")
        )
    )

    return (
        inspected
        .select(
            "*",
            "geometry_result.*"
        )
        .drop("geometry_result")
        .withColumn(
            "rejection_reason",
            F.coalesce(
                F.col("rejection_reason"),
                F.col("geometry_rejection_reason")
            )
        )
        .withColumn(
            "quality_status",
            F.when(
                F.col("rejection_reason").isNull(),
                F.lit("valid")
            ).otherwise(
                F.lit("invalid")
            )
        )
    )
def split_valid_geometries(
    roads: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Sépare les routes valides des routes rejetées."""

    valid = roads.filter(
        F.col("quality_status") == "valid"
    )

    rejected = roads.filter(
        F.col("quality_status") == "invalid"
    )

    return valid, rejected
# =====================================================
# Schéma définitif Silver OSM
# =====================================================

SILVER_COLUMNS = [
    # Identifiants
    "road_segment_id",
    "osm_id",
    "snapshot_date",
    "snapshot_sha256",
    "geometry_sha256",

    # Informations routières
    "code",
    "fclass",
    "road_class_group",
    "name",
    "ref",
    "oneway",
    "maxspeed",
    "layer",
    "bridge",
    "tunnel",

    # Informations géospatiales
    "geometry_wkb",
    "geometry_crs",
    "source_geometry_crs",
    "geometry_type",
    "length_m",
    "min_lon",
    "min_lat",
    "max_lon",
    "max_lat",

    # Qualité
    "quality_status",

    # Traçabilité
    "source_url",
    "source_format",
    "source_file",
    "layer_name",
    "license",
    "attribution",
    "downloaded_at_utc",
    "run_id",
    "bronze_ingested_at_utc",
    "silver_ingested_at_utc",
    "silver_job"
]
def prepare_silver(roads: DataFrame) -> DataFrame:
    """Prépare les colonnes définitives de Silver OSM."""

    return (
        roads
        .withColumn(
            "source_geometry_crs",
            F.col("geometry_crs")
        )
        .withColumn(
            "geometry_wkb",
            F.col("normalized_wkb")
        )
        .withColumn(
            "geometry_crs",
            F.col("normalized_crs")
        )
        .withColumn(
            "silver_ingested_at_utc",
            F.current_timestamp()
        )
        .withColumn(
            "silver_job",
            F.lit(JOB_NAME)
        )
        .select(*SILVER_COLUMNS)
    )
def deduplicate_roads(roads: DataFrame) -> DataFrame:
    """Conserve une seule route par clé métier."""

    window = Window.partitionBy(
        *BUSINESS_KEY
    ).orderBy(
        F.col("downloaded_at_utc").desc_nulls_last(),
        F.col("bronze_ingested_at_utc").desc_nulls_last(),
        F.col("run_id").desc_nulls_last()
    )

    return (
        roads
        .withColumn(
            "_row_number",
            F.row_number().over(window)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


# =====================================================
# Gestion de la quarantaine OSM
# =====================================================

def quarantine_rejections(
    rejected_metadata: DataFrame,
    rejected_geometries: DataFrame
) -> dict:
    """Enregistre les routes invalides avec leurs motifs de rejet."""

    metadata_to_quarantine = rejected_metadata.withColumn(
        "quality_status", F.lit("invalid")
    )

    geometry_to_quarantine = rejected_geometries.withColumn(
        "quality_status", F.lit("invalid")
    )

    metadata_count = write_quarantine(
        metadata_to_quarantine,
        QUARANTINE_METADATA_TABLE,
        JOB_NAME
    )

    geometry_count = write_quarantine(
        geometry_to_quarantine,
        QUARANTINE_GEOMETRY_TABLE,
        JOB_NAME
    )

    return {
        "metadata_rejections": metadata_count,
        "geometry_rejections": geometry_count,
        "total_rejections": metadata_count + geometry_count
    }
# =====================================================
# Publication Silver dans Delta Lake
# =====================================================

def write_silver(
    spark: SparkSession,
    roads: DataFrame,
    table: str = SILVER_TABLE
) -> int:
    """Publie les routes Silver de manière idempotente."""

    row_count = roads.count()

    if row_count == 0:
        print(
            "[Silver OSM] Aucune route à publier."
        )
        return 0

    # 1. Première écriture
    if not table_exists(spark, table, "delta"):

        (
            roads.write
            .format("delta")
            .mode("errorifexists")
            .save(table)
        )

        print(
            f"[Silver OSM] Table créée : {table}"
        )

        print(
            f"[Silver OSM] Routes écrites : {row_count}"
        )

        return row_count

    # 2. Chargement de la table Delta existante
    delta_table = DeltaTable.forPath(
        spark,
        table
    )

    # 3. Construction de la condition MERGE
    merge_condition = " AND ".join(
        f"target.{column} = source.{column}"
        for column in BUSINESS_KEY
    )

    # 4. Insertion uniquement des nouvelles clés
    (
        delta_table.alias("target")
        .merge(
            roads.alias("source"),
            merge_condition
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(
        f"[Silver OSM] MERGE terminé : {table}"
    )

    print(
        f"[Silver OSM] Routes traitées : {row_count}"
    )

    return row_count
# =====================================================
# Statistiques géospatiales
# =====================================================

def compute_geometry_statistics(
    roads: DataFrame
) -> dict:
    """Calcule les statistiques du réseau routier Silver."""

    global_stats = roads.agg(
        F.count("*").alias("road_count"),

        F.min("length_m").alias("min_length_m"),

        F.max("length_m").alias("max_length_m"),

        F.avg("length_m").alias("avg_length_m"),

        F.sum("length_m").alias("total_length_m"),

        F.min("min_lon").alias("west"),

        F.min("min_lat").alias("south"),

        F.max("max_lon").alias("east"),

        F.max("max_lat").alias("north")

    ).first().asDict()

    total_length_m = global_stats["total_length_m"]

    global_stats["total_length_km"] = (
        total_length_m / 1000
        if total_length_m is not None
        else None
    )

    class_distribution = (
        roads
        .groupBy("road_class_group")
        .agg(
            F.count("*").alias("road_count"),

            F.sum("length_m").alias(
                "total_length_m"
            ),

            F.avg("length_m").alias(
                "avg_length_m"
            )
        )
        .orderBy(F.desc("road_count"))
        .collect()
    )

    geometry_distribution = (
        roads
        .groupBy("geometry_type")
        .count()
        .collect()
    )

    snapshot_distribution = (
        roads
        .groupBy(
            "snapshot_date",
            "snapshot_sha256"
        )
        .count()
        .collect()
    )

    return {
        "global": global_stats,

        "road_class_distribution": [
            row.asDict()
            for row in class_distribution
        ],

        "geometry_type_distribution": [
            row.asDict()
            for row in geometry_distribution
        ],

        "snapshot_distribution": [
            row.asDict()
            for row in snapshot_distribution
        ]
    }
# =====================================================
# Rapport qualité JSON
# =====================================================

def save_quality_report(
    spark: SparkSession,
    counters: dict,
    geometry_statistics: dict,
    quality_result: dict,
    status: str,
    bronze_table: str = BRONZE_TABLE,
    silver_table: str = SILVER_TABLE
) -> str:
    """Enregistre le rapport qualité OSM dans MinIO."""

    now = datetime.now(timezone.utc)

    timestamp = now.strftime(
        "%Y%m%dT%H%M%SZ"
    )

    report_id = uuid4().hex[:8]

    report_path = (
        f"{REPORT_ROOT}/"
        f"quality_{timestamp}_{report_id}.json"
    )

    report = {
        "job_name": JOB_NAME,

        "generated_at_utc": now.isoformat(),

        "status": status,

        "bronze_table": bronze_table,

        "silver_table": silver_table,

        "business_key": BUSINESS_KEY,

        "target_crs": TARGET_CRS,

        "allowed_road_classes": list(
            ALLOWED_ROAD_CLASSES
        ),

        "counters": counters,

        "geometry_statistics": geometry_statistics,

        "quality_success": quality_result.get(
            "success"
        ),

        "great_expectations": quality_result
    }

    content = json.dumps(
        report,
        indent=2,
        ensure_ascii=False,
        default=str
    )

    # Accès au système de fichiers Hadoop S3A
    jvm = spark._jvm

    hadoop_conf = (
        spark.sparkContext
        ._jsc
        .hadoopConfiguration()
    )

    path = jvm.org.apache.hadoop.fs.Path(
        report_path
    )

    filesystem = path.getFileSystem(
        hadoop_conf
    )

    filesystem.mkdirs(
        path.getParent()
    )

    output_stream = filesystem.create(
        path,
        False
    )

    try:
        output_stream.write(
            bytearray(
                content.encode("utf-8")
            )
        )

    finally:
        output_stream.close()

    print(
        f"[Silver OSM] Rapport qualité : "
        f"{report_path}"
    )

    return report_path
# =====================================================
# Pipeline principal Bronze -> Silver OSM
# =====================================================

def run(
    spark: SparkSession,
    bronze_table: str = BRONZE_TABLE,
    silver_table: str = SILVER_TABLE
) -> dict:
    """Exécute le pipeline complet Silver OSM."""

    print("=" * 60)
    print("METEOROUTE - SILVER OSM PIPELINE")
    print("=" * 60)

    counters = {}
    geometry_statistics = {}
    quality_result = {}
    cached_dataframes = []

    def persist_dataframe(dataframe):
        cached = dataframe.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        cached_dataframes.append(cached)

        return cached

    try:

        # =============================================
        # 1. Lecture Bronze
        # =============================================

        print("\n[1/11] Lecture Bronze OSM")

        bronze = persist_dataframe(
            read_bronze(spark, bronze_table)
        )

        counters["bronze_rows"] = bronze.count()

        print(
            "Routes Bronze :",
            counters["bronze_rows"]
        )

        # =============================================
        # 2. Filtrage des catégories
        # =============================================

        print("\n[2/11] Filtrage routier")

        selected, excluded = filter_road_classes(
            bronze
        )

        selected = persist_dataframe(selected)

        counters["selected_rows"] = selected.count()

        counters["excluded_rows"] = (
            counters["bronze_rows"]
            - counters["selected_rows"]
        )

        print(
            "Routes sélectionnées :",
            counters["selected_rows"]
        )

        print(
            "Routes exclues :",
            counters["excluded_rows"]
        )

        # =============================================
        # 3. Classification et métadonnées
        # =============================================

        print("\n[3/11] Validation des métadonnées")

        classified = add_road_class_group(
            selected
        )

        validated_metadata = persist_dataframe(
            validate_metadata(classified)
        )

        valid_metadata, rejected_metadata = (
            split_valid_metadata(
                validated_metadata
            )
        )

        counters["valid_metadata_rows"] = (
            valid_metadata.count()
        )

        counters["rejected_metadata_rows"] = (
            rejected_metadata.count()
        )

        print(
            "Métadonnées valides :",
            counters["valid_metadata_rows"]
        )

        print(
            "Métadonnées rejetées :",
            counters["rejected_metadata_rows"]
        )

        # =============================================
        # 4. Identification des routes
        # =============================================

        print("\n[4/11] Identification des segments")

        identified = add_road_identifiers(
            valid_metadata
        )

        # =============================================
        # 5. Validation géométrique
        # =============================================

        print("\n[5/11] Validation géométrique")

        validated_geometries = persist_dataframe(
            validate_geometries(identified)
        )

        valid_geometries, rejected_geometries = (
            split_valid_geometries(
                validated_geometries
            )
        )

        counters["valid_geometry_rows"] = (
            valid_geometries.count()
        )

        counters["rejected_geometry_rows"] = (
            rejected_geometries.count()
        )

        print(
            "Géométries valides :",
            counters["valid_geometry_rows"]
        )

        print(
            "Géométries rejetées :",
            counters["rejected_geometry_rows"]
        )

        # =============================================
        # 6. Quarantaine
        # =============================================

        print("\n[6/11] Gestion de la quarantaine")

        quarantine_result = quarantine_rejections(
            rejected_metadata,
            rejected_geometries
        )

        counters["quarantine"] = quarantine_result

        print(
            json.dumps(
                quarantine_result,
                indent=2
            )
        )

        # =============================================
        # 7. Préparation Silver
        # =============================================

        print("\n[7/11] Préparation Silver")

        silver_prepared = prepare_silver(
            valid_geometries
        )

        counters["silver_columns"] = len(
            silver_prepared.columns
        )

        # =============================================
        # 8. Déduplication
        # =============================================

        print("\n[8/11] Déduplication")

        silver_final = persist_dataframe(
            deduplicate_roads(silver_prepared)
        )

        counters["silver_final_rows"] = (
            silver_final.count()
        )

        counters["duplicates_removed"] = (
            counters["valid_geometry_rows"]
            - counters["silver_final_rows"]
        )

        print(
            "Doublons supprimés :",
            counters["duplicates_removed"]
        )

        print(
            "Routes Silver finales :",
            counters["silver_final_rows"]
        )

        # Libération des caches intermédiaires
        # Le DataFrame Silver final est matérialisé.

        for dataframe in cached_dataframes[:-1]:
            dataframe.unpersist()

        # =============================================
        # 9. Statistiques géospatiales
        # =============================================

        print("\n[9/11] Statistiques géospatiales")

        geometry_statistics = (
            compute_geometry_statistics(
                silver_final
            )
        )

        print(
            json.dumps(
                geometry_statistics,
                indent=2,
                default=str
            )
        )

        # Protection contre une publication vide

        if counters["silver_final_rows"] == 0:

            quality_result = {
                "success": False,
                "reason": "NO_VALID_ROADS"
            }

            save_quality_report(
                spark=spark,
                counters=counters,
                geometry_statistics=geometry_statistics,
                quality_result=quality_result,
                status="blocked",
                bronze_table=bronze_table,
                silver_table=silver_table
            )

            raise RuntimeError(
                "Aucune route valide à publier."
            )

        # =============================================
        # 10. Great Expectations
        # =============================================

        print("\n[10/11] Great Expectations")

        quality_result = validate_osm_dataframe(
            silver_final
        )

        print(
            json.dumps(
                quality_result["statistics"],
                indent=2
            )
        )

        if not quality_result["success"]:

            counters["silver_processed_rows"] = 0

            save_quality_report(
                spark=spark,
                counters=counters,
                geometry_statistics=geometry_statistics,
                quality_result=quality_result,
                status="blocked",
                bronze_table=bronze_table,
                silver_table=silver_table
            )

            raise RuntimeError(
                "Contrôle qualité OSM échoué. "
                "Publication Silver bloquée."
            )

        # =============================================
        # 11. Publication Delta Lake
        # =============================================

        print("\n[11/11] Publication Silver Delta")

        counters["silver_processed_rows"] = (
            write_silver(
                spark,
                silver_final,
                silver_table
            )
        )

        # =============================================
        # Rapport qualité final
        # =============================================

        report_path = save_quality_report(
            spark=spark,
            counters=counters,
            geometry_statistics=geometry_statistics,
            quality_result=quality_result,
            status="success",
            bronze_table=bronze_table,
            silver_table=silver_table
        )

        print("\n" + "=" * 60)
        print("PIPELINE SILVER OSM TERMINE")
        print("=" * 60)

        print(
            json.dumps(
                counters,
                indent=2
            )
        )

        return {
            "status": "success",
            "counters": counters,
            "geometry_statistics": geometry_statistics,
            "quality_success": quality_result["success"],
            "report_path": report_path
        }

    finally:

        for dataframe in reversed(
            cached_dataframes
        ):
            dataframe.unpersist()
# =====================================================
# Point d'entrée CLI
# =====================================================

def main():
    """Point d'entrée du pipeline batch Silver OSM."""

    parser = argparse.ArgumentParser(
        description=(
            "MeteoRoute Morocco - "
            "Pipeline Bronze vers Silver OSM"
        )
    )

    parser.add_argument(
        "--bronze-table",
        default=BRONZE_TABLE,
        help="Chemin de la table Bronze OSM"
    )

    parser.add_argument(
        "--silver-table",
        default=SILVER_TABLE,
        help="Chemin de la table Silver OSM"
    )

    args = parser.parse_args()

    spark = get_spark(JOB_NAME)

    try:

        run(
            spark=spark,
            bronze_table=args.bronze_table,
            silver_table=args.silver_table
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()