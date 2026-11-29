"""
MeteoRoute Morocco - Construction des buffers météorologiques.

Responsabilités :
- Charger les zones météorologiques.
- Construire les points géographiques.
- Créer des buffers en unités métriques.
- Normaliser les géométries vers EPSG:4326.
- Valider les polygones générés.
- Préparer les zones pour la jointure spatiale.
"""

from __future__ import annotations

import argparse
import math

from pyproj import CRS, Geod, Transformer

from shapely.geometry import Point
from shapely.ops import transform

from common.zones import load_zones
import geopandas as gpd
import shapely

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.spark_session import get_spark
from delta.tables import DeltaTable
from common.spark_session import table_exists

# Configuration générale

JOB_NAME = "build_zone_buffers"

TARGET_CRS = "EPSG:4326"

GEOD = Geod(ellps="WGS84")
DEFAULT_BUFFER_RADIUS_KM = 10.0

BUFFER_QUAD_SEGS = 64
def build_local_crs(
    latitude: float,
    longitude: float
) -> CRS:
    """Construire une projection métrique locale AEQD."""

    if not math.isfinite(latitude):
        raise ValueError("Latitude non finie")

    if not math.isfinite(longitude):
        raise ValueError("Longitude non finie")

    if not -90 <= latitude <= 90:
        raise ValueError("Latitude invalide")

    if not -180 <= longitude <= 180:
        raise ValueError("Longitude invalide")

    return CRS.from_proj4(
        f"+proj=aeqd "
        f"+lat_0={latitude} "
        f"+lon_0={longitude} "
        f"+datum=WGS84 "
        f"+units=m "
        f"+no_defs"
    )
def build_zone_buffer(
    latitude: float,
    longitude: float,
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM
):
    """Construire un buffer météo en EPSG:4326."""

    if not math.isfinite(radius_km) or radius_km <= 0:
        raise ValueError(
            "Le rayon doit être strictement positif et fini"
        )

    local_crs = build_local_crs(
        latitude,
        longitude
    )

    to_local = Transformer.from_crs(
        TARGET_CRS,
        local_crs,
        always_xy=True
    )

    to_wgs84 = Transformer.from_crs(
        local_crs,
        TARGET_CRS,
        always_xy=True
    )

    # Point géographique : longitude, latitude
    center = Point(longitude, latitude)

    # Conversion vers la projection métrique
    center_local = transform(
        to_local.transform,
        center
    )

    # Conversion du rayon en mètres
    radius_m = radius_km * 1000

    # Construction du buffer métrique
    buffer_local = center_local.buffer(
        radius_m,
        quad_segs=BUFFER_QUAD_SEGS
    )

    # Retour vers EPSG:4326
    buffer_wgs84 = transform(
        to_wgs84.transform,
        buffer_local
    )

    # Validation du résultat
    if buffer_wgs84.is_empty:
        raise ValueError("Buffer vide")

    if not buffer_wgs84.is_valid:
        raise ValueError("Buffer invalide")

    if buffer_wgs84.geom_type != "Polygon":
        raise ValueError("Le buffer doit être un Polygon")

    if not buffer_wgs84.covers(center):
        raise ValueError(
            "Le buffer ne contient pas son centre"
        )

    return buffer_wgs84
def compute_buffer_statistics(
    latitude: float,
    longitude: float,
    buffer_geometry,
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM
) -> dict:
    """Calculer les statistiques géodésiques du buffer."""

    expected_radius_m = radius_km * 1000

    distances = []

    # Calcul des distances entre le centre et les sommets
    for lon, lat in buffer_geometry.exterior.coords[:-1]:

        _, _, distance_m = GEOD.inv(
            longitude,
            latitude,
            lon,
            lat
        )

        distances.append(distance_m)

    # Superficie et périmètre géodésiques
    area_m2, perimeter_m = (
        GEOD.geometry_area_perimeter(buffer_geometry)
    )

    area_m2 = abs(area_m2)

    # Superficie théorique d'un cercle
    theoretical_area_m2 = (
        math.pi * expected_radius_m ** 2
    )

    max_radius_error_m = max(
        abs(distance - expected_radius_m)
        for distance in distances
    )

    area_error_pct = (
        abs(area_m2 - theoretical_area_m2)
        / theoretical_area_m2
        * 100
    )

    return {
        "expected_radius_m": expected_radius_m,
        "min_radius_m": min(distances),
        "max_radius_m": max(distances),
        "avg_radius_m": sum(distances) / len(distances),
        "max_radius_error_m": max_radius_error_m,
        "area_km2": area_m2 / 1_000_000,
        "theoretical_area_km2": (
            theoretical_area_m2 / 1_000_000
        ),
        "area_error_pct": area_error_pct,
        "perimeter_km": perimeter_m / 1000,
        "vertex_count": len(distances)
    }
MAX_RADIUS_ERROR_M = 1.0

MAX_AREA_ERROR_PCT = 0.1
def build_all_zone_buffers(
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM,
    pilot_only: bool = False
) -> list[dict]:
    """Construire et valider les buffers météorologiques."""

    zones = load_zones(
        pilot_only=pilot_only
    )

    buffers = []

    for zone in zones:

        # Construction du buffer
        geometry = build_zone_buffer(
            latitude=zone.latitude,
            longitude=zone.longitude,
            radius_km=radius_km
        )

        # Statistiques géodésiques
        stats = compute_buffer_statistics(
            latitude=zone.latitude,
            longitude=zone.longitude,
            buffer_geometry=geometry,
            radius_km=radius_km
        )

        # Validation du rayon
        if stats["max_radius_error_m"] > MAX_RADIUS_ERROR_M:
            raise ValueError(
                f"Erreur de rayon pour {zone.zone_id}"
            )

        # Validation de la superficie
        if stats["area_error_pct"] > MAX_AREA_ERROR_PCT:
            raise ValueError(
                f"Erreur de superficie pour {zone.zone_id}"
            )

        min_lon, min_lat, max_lon, max_lat = geometry.bounds

        buffers.append({
            "zone_id": zone.zone_id,
            "zone_name": zone.zone_name,
            "latitude": zone.latitude,
            "longitude": zone.longitude,
            "region": zone.region,
            "climate_group": zone.climate_group,
            "pilot": zone.pilot,
            "buffer_radius_km": radius_km,
            "geometry": geometry,
            "geometry_crs": TARGET_CRS,
            "geometry_type": geometry.geom_type,
            "min_lon": min_lon,
            "min_lat": min_lat,
            "max_lon": max_lon,
            "max_lat": max_lat,
            "quality_status": "valid",
            **stats
        })

    return buffers
def build_zones_geodataframe(
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM,
    pilot_only: bool = False
) -> gpd.GeoDataFrame:
    """Construire le GeoDataFrame des buffers météo."""

    buffers = build_all_zone_buffers(
        radius_km=radius_km,
        pilot_only=pilot_only
    )

    gdf = gpd.GeoDataFrame(
        buffers,
        geometry="geometry",
        crs=TARGET_CRS
    )

    # Validation du GeoDataFrame
    if gdf.empty:
        raise ValueError("GeoDataFrame vide")

    if gdf["zone_id"].duplicated().any():
        raise ValueError("Zones météorologiques dupliquées")

    if gdf.geometry.isna().any():
        raise ValueError("Géométries manquantes")

    if gdf.geometry.is_empty.any():
        raise ValueError("Géométries vides")

    if not gdf.geometry.is_valid.all():
        raise ValueError("Géométries invalides")

    if not (gdf.geometry.geom_type == "Polygon").all():
        raise ValueError("Types géométriques invalides")

    if gdf.crs != CRS.from_user_input(TARGET_CRS):
        raise ValueError("CRS incorrect")

    return gdf
SILVER_TABLE = "s3a://silver/zone_buffers"

BUFFER_METHOD = "aeqd_geodesic"

BUFFER_BUSINESS_KEY = [
    "zone_id",
    "buffer_radius_km"
]
BUFFER_SCHEMA = T.StructType([

    # Identification de la zone
    T.StructField("zone_id", T.StringType(), False),
    T.StructField("zone_name", T.StringType(), False),

    # Coordonnées du centre
    T.StructField("latitude", T.DoubleType(), False),
    T.StructField("longitude", T.DoubleType(), False),

    # Métadonnées
    T.StructField("region", T.StringType(), False),
    T.StructField("climate_group", T.StringType(), False),
    T.StructField("pilot", T.BooleanType(), False),

    # Configuration du buffer
    T.StructField("buffer_radius_km", T.DoubleType(), False),
    T.StructField("buffer_method", T.StringType(), False),

    # Géométrie
    T.StructField("geometry_wkb", T.BinaryType(), False),
    T.StructField("geometry_crs", T.StringType(), False),
    T.StructField("geometry_type", T.StringType(), False),

    # Limites géographiques
    T.StructField("min_lon", T.DoubleType(), False),
    T.StructField("min_lat", T.DoubleType(), False),
    T.StructField("max_lon", T.DoubleType(), False),
    T.StructField("max_lat", T.DoubleType(), False),

    # Statistiques géodésiques
    T.StructField("expected_radius_m", T.DoubleType(), False),
    T.StructField("min_radius_m", T.DoubleType(), False),
    T.StructField("max_radius_m", T.DoubleType(), False),
    T.StructField("avg_radius_m", T.DoubleType(), False),
    T.StructField("max_radius_error_m", T.DoubleType(), False),
    T.StructField("area_km2", T.DoubleType(), False),
    T.StructField("theoretical_area_km2", T.DoubleType(), False),
    T.StructField("area_error_pct", T.DoubleType(), False),
    T.StructField("perimeter_km", T.DoubleType(), False),
    T.StructField("vertex_count", T.IntegerType(), False),

    # Qualité
    T.StructField("quality_status", T.StringType(), False)
])
def build_buffers_spark_dataframe(
    spark: SparkSession,
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM,
    pilot_only: bool = False
) -> DataFrame:
    """Convertir les buffers météo en Spark DataFrame."""

    gdf = build_zones_geodataframe(
        radius_km=radius_km,
        pilot_only=pilot_only
    )

    records = []

    for buffer in gdf.to_dict(orient="records"):

        # Récupération de la géométrie Shapely
        geometry = buffer.pop("geometry")

        # Sérialisation en WKB
        buffer["geometry_wkb"] = shapely.to_wkb(
            geometry
        )

        # Traçabilité de la méthode
        buffer["buffer_method"] = BUFFER_METHOD

        # Normalisation des types Python
        buffer["pilot"] = bool(buffer["pilot"])

        buffer["vertex_count"] = int(
            buffer["vertex_count"]
        )

        # Respect de l'ordre du schéma Spark
        record = {
            field.name: buffer[field.name]
            for field in BUFFER_SCHEMA.fields
        }

        records.append(record)

    # Construction du DataFrame Spark
    df = spark.createDataFrame(
        records,
        schema=BUFFER_SCHEMA
    )

    # Ajout des métadonnées Lakehouse
    df = (
        df
        .withColumn(
            "silver_ingested_at_utc",
            F.current_timestamp()
        )
        .withColumn(
            "silver_job",
            F.lit(JOB_NAME)
        )
    )

    return df
def write_silver(
    spark: SparkSession,
    df: DataFrame,
    table: str = SILVER_TABLE
) -> int:
    """Publier les buffers dans Delta Lake."""

    row_count = df.count()

    if row_count == 0:
        raise ValueError("Aucun buffer a publier")

    # Verification de la cle metier
    duplicates = (
        df.groupBy(*BUFFER_BUSINESS_KEY)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates > 0:
        raise ValueError(
            "Cles metier dupliquees dans les buffers"
        )

    # Creation initiale de la table
    if not table_exists(spark, table, "delta"):

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .save(table)
        )

        print(f"Table Silver creee : {table}")

        return row_count

    # Chargement de la table existante
    target = DeltaTable.forPath(spark, table)

    merge_condition = " AND ".join(
        f"target.{column} = source.{column}"
        for column in BUFFER_BUSINESS_KEY
    )

    # Colonnes a comparer pour detecter les modifications
    compare_columns = [
        column
        for column in df.columns
        if column not in BUFFER_BUSINESS_KEY
        and column not in [
            "silver_ingested_at_utc",
            "silver_job"
        ]
    ]

    update_condition = " OR ".join(
        f"NOT (target.{column} <=> source.{column})"
        for column in compare_columns
    )

    # MERGE idempotent
    (
        target.alias("target")
        .merge(
            df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll(
            condition=update_condition
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"MERGE Silver termine : {table}")

    return row_count
def run(
    spark: SparkSession,
    radius_km: float = DEFAULT_BUFFER_RADIUS_KM,
    pilot_only: bool = False,
    silver_table: str = SILVER_TABLE
) -> None:
    """Executer le pipeline de construction des buffers."""

    print("=" * 70)
    print("METEOROUTE - CONSTRUCTION DES BUFFERS")
    print("=" * 70)

    print(f"Rayon des buffers : {radius_km} km")
    print(f"Zones pilotes uniquement : {pilot_only}")
    print(f"Table Silver : {silver_table}")

    # 1. Construction des buffers
    print("\n[1/4] Construction des buffers...")

    buffers_df = build_buffers_spark_dataframe(
        spark,
        radius_km=radius_km,
        pilot_only=pilot_only
    ).cache()

    try:
        # 2. Validation
        print("\n[2/4] Validation des buffers...")

        expected_zones = len(
            load_zones(pilot_only=pilot_only)
        )

        total = buffers_df.count()

        distinct_zones = (
            buffers_df.select("zone_id")
            .distinct()
            .count()
        )

        invalid = buffers_df.filter(
            ~F.col("quality_status").eqNullSafe("valid")
        ).count()

        print(f"Zones attendues : {expected_zones}")
        print(f"Buffers generes : {total}")
        print(f"Zones distinctes : {distinct_zones}")
        print(f"Buffers invalides : {invalid}")

        if (
            total != expected_zones
            or distinct_zones != expected_zones
            or invalid > 0
        ):
            raise ValueError(
                "Validation des buffers echouee"
            )

        # 3. Statistiques
        print("\n[3/4] Statistiques geographiques...")

        buffers_df.agg(
            F.count("*").alias("total_buffers"),
            F.round(
                F.avg("area_km2"), 4
            ).alias("avg_area_km2"),
            F.max(
                "max_radius_error_m"
            ).alias("max_radius_error_m"),
            F.max(
                "area_error_pct"
            ).alias("max_area_error_pct")
        ).show(truncate=False)

        # 4. Publication Delta
        print("\n[4/4] Publication dans Silver...")

        processed = write_silver(
            spark,
            buffers_df,
            silver_table
        )

        print("\n" + "=" * 70)
        print("PIPELINE TERMINE AVEC SUCCES")
        print(f"Buffers traites : {processed}")
        print(f"Destination : {silver_table}")
        print("=" * 70)

    finally:
        buffers_df.unpersist()
def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Construire les buffers geographiques "
            "des zones meteorologiques MeteoRoute"
        )
    )

    parser.add_argument(
        "--radius-km",
        type=float,
        default=DEFAULT_BUFFER_RADIUS_KM,
        help="Rayon des buffers en kilometres"
    )

    parser.add_argument(
        "--pilot-only",
        action="store_true",
        help="Construire uniquement les zones pilotes"
    )

    parser.add_argument(
        "--silver-table",
        default=SILVER_TABLE,
        help="Chemin de la table Delta de destination"
    )

    args = parser.parse_args()

    if not math.isfinite(args.radius_km) or args.radius_km <= 0:
        parser.error(
            "--radius-km doit etre un nombre positif et fini"
        )

    spark = get_spark(JOB_NAME)

    try:
        run(
            spark,
            radius_km=args.radius_km,
            pilot_only=args.pilot_only,
            silver_table=args.silver_table
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()