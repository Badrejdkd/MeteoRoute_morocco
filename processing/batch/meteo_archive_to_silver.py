"""Voie batch — données météorologiques historiques Bronze -> Silver.

Entrée : s3a://bronze/meteo_archive_raw
Sortie : s3a://silver/meteo_hourly
Quarantaine : s3a://quarantine/meteo_archive

Grain : 1 ligne = 1 observation horaire par zone et modèle météo.

Traitements :
    - Parsing des réponses JSON Open-Meteo.
    - Validation de la structure des tableaux.
    - Transformation des tableaux en observations horaires.
    - Normalisation des colonnes et des types.
    - Contrôles de qualité.
    - Gestion de la quarantaine.
    - Déduplication et écriture Delta Lake idempotente.

État : fonctions du pipeline jusqu’à l’étape 3.17.
    Assemblage run() et main() à venir.
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from common import settings
from common.spark_session import get_spark, table_exists, table_format
from common.zones import load_zones

from quality.meteo_expectations import validate_meteo_dataframe
from quality.quarantine import write_quarantine
from delta.tables import DeltaTable
import json
from datetime import datetime, timezone
from uuid import uuid4

# ============================================================
# 1. Configuration
# ============================================================

JOB_NAME = "meteo_archive_to_silver"

SILVER_TABLE = "s3a://silver/meteo_hourly"

QUARANTINE_TABLE = "s3a://quarantine/meteo_archive"
QUARANTINE_BLOCKS = f"{QUARANTINE_TABLE}/blocks"
QUARANTINE_ROWS = f"{QUARANTINE_TABLE}/rows"


BUSINESS_KEY = [
    "zone_id",
    "valid_time_utc",
    "data_type",
    "source_model",
]


SILVER_COLUMNS = [
    "zone_id",
    "valid_time_utc",
    "fetched_at_utc",
    "data_type",
    "source_model",
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "weather_code",
    "wind_speed_kmh",
    "wind_gusts_kmh",
    "quality_status",
    "landing_object",
    "payload_sha256",
    "silver_ingested_at_utc",
    "silver_job",
]


# ============================================================
# 2. Schéma JSON Open-Meteo
# ============================================================

HOURLY_SCHEMA = T.StructType([
    T.StructField("timezone", T.StringType()),
    T.StructField("utc_offset_seconds", T.IntegerType()),

    T.StructField(
        "hourly_units",
        T.MapType(
            T.StringType(),
            T.StringType(),
        ),
    ),

    T.StructField("hourly", T.StructType([
        T.StructField("time", T.ArrayType(T.StringType())),
        T.StructField("temperature_2m", T.ArrayType(T.DoubleType())),
        T.StructField("relative_humidity_2m", T.ArrayType(T.DoubleType())),
        T.StructField("precipitation", T.ArrayType(T.DoubleType())),
        T.StructField("weather_code", T.ArrayType(T.IntegerType())),
        T.StructField("wind_speed_10m", T.ArrayType(T.DoubleType())),
        T.StructField("wind_gusts_10m", T.ArrayType(T.DoubleType())),
    ])),
])


HOURLY_FIELDS = [
    "time",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "weather_code",
    "wind_speed_10m",
    "wind_gusts_10m",
]


EXPECTED_UNITS = {
    "time": "iso8601",
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "precipitation": "mm",
    "weather_code": "wmo code",
    "wind_speed_10m": "km/h",
    "wind_gusts_10m": "km/h",
}


WEATHER_COLUMNS = [
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "weather_code",
    "wind_speed_kmh",
    "wind_gusts_kmh",
]


# ============================================================
# 3. Lecture Bronze
# ============================================================

def read_bronze(
    spark: SparkSession,
    table: str,
) -> DataFrame:
    """Charge les données météorologiques historiques Bronze."""

    return spark.read.format(table_format()).load(table)


# ============================================================
# 4. Parsing JSON
# ============================================================

def parse_payloads(bronze: DataFrame) -> DataFrame:
    """Transforme le JSON brut en structure Spark exploitable."""

    return bronze.withColumn(
        "parsed_json",
        F.from_json(F.col("payload_json"), HOURLY_SCHEMA),
    )


# ============================================================
# 5. Validation structurelle
# ============================================================

def validate_structure(parsed: DataFrame) -> DataFrame:
    """Identifie les réponses API dont la structure est invalide."""

    hourly = F.col("parsed_json.hourly")
    time_array = hourly.getField("time")

    expected_hours = (
        F.datediff(F.col("end_date"), F.col("start_date")) + 1
    ) * 24

    # Vérification de la présence du tableau temporel.
    arrays_valid = time_array.isNotNull()

    # Vérification de la taille des tableaux météo.
    for field in HOURLY_FIELDS:

        if field == "time":
            continue

        values = hourly.getField(field)

        arrays_valid = (
            arrays_valid
            & values.isNotNull()
            & (F.size(values) == F.size(time_array))
        )

    # Vérification des unités de mesure.
    units_valid = F.lit(True)

    for field, unit in EXPECTED_UNITS.items():

        units_valid = (
            units_valid
            & (
                F.col("parsed_json.hourly_units").getItem(field)
                == F.lit(unit)
            )
        )

    # Séquence horaire attendue (session Spark en UTC).
    expected_time_array = F.when(
        F.col("start_date").isNotNull()
        & F.col("end_date").isNotNull()
        & (F.col("end_date") >= F.col("start_date")),
        F.transform(
            F.sequence(
                F.col("start_date").cast("timestamp"),
                F.col("end_date").cast("timestamp")
                + F.expr("INTERVAL 23 HOURS"),
                F.expr("INTERVAL 1 HOUR"),
            ),
            lambda timestamp: F.date_format(timestamp, "yyyy-MM-dd'T'HH:mm"),
        ),
    )

    return parsed.withColumn(
        "rejection_reason",
        F.when(
            F.col("parsed_json").isNull()
            | hourly.isNull(),
            F.lit("INVALID_JSON"),
        )

        .when(
            ~F.coalesce(
                F.col("sha256_verified"),
                F.lit(False),
            ),
            F.lit("INVALID_CHECKSUM"),
        )

        .when(
            F.col("zone_id").isNull()
            | F.col("source_model").isNull()
            | F.col("fetched_at_utc").isNull()
            | F.col("start_date").isNull()
            | F.col("end_date").isNull()
            | (F.col("end_date") < F.col("start_date")),
            F.lit("INVALID_METADATA"),
        )

        .when(
            ~F.coalesce(
                F.col("data_type") == "historical",
                F.lit(False),
            ),
            F.lit("INVALID_DATA_TYPE"),
        )

        .when(
            ~F.coalesce(
                F.col("parsed_json.timezone").isin("GMT", "UTC")
                & (
                    F.col("parsed_json.utc_offset_seconds") == 0
                ),
                F.lit(False),
            ),
            F.lit("INVALID_TIMEZONE"),
        )

        .when(
            ~F.coalesce(arrays_valid, F.lit(False)),
            F.lit("INCONSISTENT_ARRAY_LENGTH"),
        )

        .when(
            F.size(time_array) != expected_hours,
            F.lit("INVALID_HOURLY_COVERAGE"),
        )

        .when(
            ~F.coalesce(time_array == expected_time_array, F.lit(False)),
            F.lit("INVALID_HOURLY_SEQUENCE"),
        )

        .when(
            ~F.coalesce(units_valid, F.lit(False)),
            F.lit("INVALID_UNITS"),
        )

        .otherwise(F.lit(None).cast("string")),
    )


# ============================================================
# 6. Séparation des blocs valides et rejetés
# ============================================================

def split_valid_blocks(
    validated: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Sépare les réponses API valides des réponses rejetées."""

    valid = validated.filter(
        F.col("rejection_reason").isNull()
    )

    rejected = validated.filter(
        F.col("rejection_reason").isNotNull()
    )

    return valid, rejected


# ============================================================
# 7. Transformation en observations horaires
# ============================================================

def flatten_hourly(valid_blocks: DataFrame) -> DataFrame:
    """Transforme les réponses API valides en observations horaires."""

    hourly = F.col("parsed_json.hourly")

    observations = valid_blocks.select(
        "zone_id",
        "fetched_at_utc",
        "data_type",
        "source_model",
        "landing_object",
        "payload_sha256",

        F.inline(
            F.arrays_zip(

                hourly.getField("time").alias(
                    "time"
                ),

                hourly.getField("temperature_2m").alias(
                    "temperature_c"
                ),

                hourly.getField("relative_humidity_2m").alias(
                    "relative_humidity_pct"
                ),

                hourly.getField("precipitation").alias(
                    "precipitation_mm"
                ),

                hourly.getField("weather_code").alias(
                    "weather_code"
                ),

                hourly.getField("wind_speed_10m").alias(
                    "wind_speed_kmh"
                ),

                hourly.getField("wind_gusts_10m").alias(
                    "wind_gusts_kmh"
                ),
            )
        ),
    )

    return (
        observations

        .withColumn(
            "valid_time_utc",
            F.expr("try_cast(time AS TIMESTAMP)")
        )

        .drop("time")

        .withColumn(
            "silver_ingested_at_utc",
            F.current_timestamp()
        )

        .withColumn(
            "silver_job",
            F.lit(JOB_NAME)
        )
    )


# ============================================================
# 8. Validation des observations horaires
# ============================================================

def validate_observations(
    observations: DataFrame,
) -> DataFrame:
    """Contrôle la qualité de chaque observation météorologique."""

    # Chargement des zones officielles depuis config/zones.csv.
    known_zones = [
        zone.zone_id for zone in load_zones()
    ]

    missing_weather = F.lit(False)
    invalid_numeric = F.lit(False)

    for field in WEATHER_COLUMNS:

        missing_weather = (
            missing_weather
            | F.col(field).isNull()
        )

        invalid_numeric = (
            invalid_numeric
            | F.isnan(F.col(field))
            | (F.abs(F.col(field)) == float("inf"))
        )

    validated = observations.withColumn(
        "rejection_reason",

        F.when(
            F.col("zone_id").isNull()
            | (F.trim(F.col("zone_id")) == "")
            | F.col("source_model").isNull()
            | (F.trim(F.col("source_model")) == "")
            | F.col("fetched_at_utc").isNull(),
            F.lit("INVALID_METADATA"),
        )

        .when(
            F.col("valid_time_utc").isNull(),
            F.lit("INVALID_TIMESTAMP"),
        )

        .when(
            ~F.col("zone_id").isin(known_zones),
            F.lit("UNKNOWN_ZONE"),
        )

        .when(
            F.col("valid_time_utc")
            != F.date_trunc("hour", F.col("valid_time_utc")),
            F.lit("INVALID_HOURLY_ALIGNMENT"),
        )

        .when(
            missing_weather,
            F.lit("MISSING_WEATHER_VALUE"),
        )

        .when(
            invalid_numeric,
            F.lit("INVALID_NUMERIC_VALUE"),
        )

        .when(
            ~F.col("relative_humidity_pct").between(0, 100),
            F.lit("INVALID_HUMIDITY"),
        )

        .when(
            F.col("precipitation_mm") < 0,
            F.lit("NEGATIVE_PRECIPITATION"),
        )

        .when(
            F.col("wind_speed_kmh") < 0,
            F.lit("NEGATIVE_WIND_SPEED"),
        )

        .when(
            F.col("wind_gusts_kmh") < 0,
            F.lit("NEGATIVE_WIND_GUSTS"),
        )

        .otherwise(F.lit(None).cast("string")),
    )

    return validated.withColumn(
        "quality_status",

        F.when(
            F.col("rejection_reason").isNull(),
            F.lit("valid"),
        )

        .otherwise(F.lit("invalid")),
    )


# ============================================================
# 9. Séparation des observations valides et invalides
# ============================================================

def split_valid_observations(
    validated: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Sépare les observations acceptées et rejetées."""

    valid = validated.filter(
        F.col("quality_status") == "valid"
    )

    rejected = validated.filter(
        F.col("quality_status") == "invalid"
    )

    return valid, rejected


# ============================================================
# 10. Validation Great Expectations
# ============================================================

def run_quality_checks(
    valid_observations: DataFrame,
) -> dict:
    """Exécute Great Expectations sur les observations acceptées."""

    report = validate_meteo_dataframe(valid_observations)

    statistics = report.get("statistics", {})

    print(f"[{JOB_NAME}] Rapport Great Expectations")

    print(
        f"Validation réussie : {report.get('success')}"
    )

    print(
        f"Règles évaluées : "
        f"{statistics.get('evaluated_expectations')}"
    )

    print(
        f"Règles réussies : "
        f"{statistics.get('successful_expectations')}"
    )

    print(
        f"Règles échouées : "
        f"{statistics.get('unsuccessful_expectations')}"
    )

    print(
        f"Taux de réussite : "
        f"{statistics.get('success_percent')} %"
    )

    return report


# ============================================================
# 11. Gestion de la quarantaine
# ============================================================

def quarantine_rejections(
    rejected_blocks: DataFrame,
    rejected_rows: DataFrame,
) -> dict:
    """Enregistre les blocs et observations rejetés."""

    block_count = write_quarantine(
        rejected=rejected_blocks.drop("parsed_json"),
        table=QUARANTINE_BLOCKS,
        job_name=JOB_NAME,
    )

    row_count = write_quarantine(
        rejected=rejected_rows,
        table=QUARANTINE_ROWS,
        job_name=JOB_NAME,
    )

    return {
        "rejected_blocks": block_count,
        "rejected_rows": row_count,
    }
# ============================================================
# 12. Déduplication des observations historiques
# ============================================================

def deduplicate_observations(
    observations: DataFrame,
) -> DataFrame:
    """Conserve une seule observation par clé métier."""

    window = Window.partitionBy(
        *BUSINESS_KEY
    ).orderBy(
        F.col("fetched_at_utc").desc_nulls_last(),
        F.col("payload_sha256").desc_nulls_last(),
        F.col("landing_object").desc_nulls_last(),
    )

    return (
        observations
        .withColumn(
            "_row_number",
            F.row_number().over(window),
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )
# ============================================================
# 13. Écriture Delta Lake idempotente
# ============================================================

def write_silver(
    observations: DataFrame,
    table: str = SILVER_TABLE,
) -> int:
    """Insère ou actualise les observations historiques."""

    spark = observations.sparkSession

    silver = observations.select(*SILVER_COLUMNS)

    count = silver.count()

    if count == 0:
        print(f"[{JOB_NAME}] Aucune observation à écrire")
        return 0

    if not table_exists(spark, table, "delta"):

        (
            silver.write
            .format("delta")
            .mode("errorifexists")
            .save(table)
        )

        print(f"[{JOB_NAME}] Table Silver créée : {table}")
        print(f"[{JOB_NAME}] Observations insérées : {count}")

    else:

        target = DeltaTable.forPath(spark, table)

        merge_condition = " AND ".join(
            f"target.{key} = source.{key}"
            for key in BUSINESS_KEY
        )

        update_condition = """
            source.fetched_at_utc > target.fetched_at_utc

            OR (
                source.fetched_at_utc = target.fetched_at_utc
                AND source.payload_sha256 > target.payload_sha256
            )

            OR (
                source.fetched_at_utc = target.fetched_at_utc
                AND source.payload_sha256 = target.payload_sha256
                AND source.landing_object > target.landing_object
            )
        """

        (
            target.alias("target")
            .merge(
                silver.alias("source"),
                merge_condition,
            )
            .whenMatchedUpdateAll(
                condition=update_condition
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"[{JOB_NAME}] MERGE Silver terminé")
        print(f"[{JOB_NAME}] Observations traitées : {count}")

    return count
# ============================================================
# 14. Sauvegarde du rapport de qualité
# ============================================================

def save_quality_report(
    spark: SparkSession,
    report: dict,
    counters: dict,
    report_root: str = "s3a://silver/_reports/meteo_archive",
) -> str:
    """Sauvegarde le rapport de qualité JSON dans MinIO."""

    now = datetime.now(timezone.utc)

    timestamp = now.strftime("%Y%m%dT%H%M%SZ")

    report_path = (
        f"{report_root.rstrip('/')}/"
        f"quality_{timestamp}_{uuid4().hex[:8]}.json"
    )

    payload = {
        "job_name": JOB_NAME,
        "generated_at_utc": now.isoformat(),
        "silver_table": SILVER_TABLE,
        "business_key": BUSINESS_KEY,
        "counters": counters,
        "quality_success": report.get("success"),
        "statistics": report.get("statistics", {}),
        "great_expectations": report,
    }

    content = json.dumps(
        payload,
        ensure_ascii=False,
        indent=2,
        default=str,
    )

    # Réutilisation de la configuration Hadoop S3A de Spark.
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()

    path = jvm.org.apache.hadoop.fs.Path(report_path)
    filesystem = path.getFileSystem(hadoop_conf)

    filesystem.mkdirs(path.getParent())

    stream = filesystem.create(path, False)

    try:
        stream.write(bytearray(content.encode("utf-8")))
    finally:
        stream.close()

    print(f"[{JOB_NAME}] Rapport sauvegardé : {report_path}")

    return report_path

# ============================================================
# 15. Contrôle de la couverture temporelle
# ============================================================

def check_temporal_coverage(observations: DataFrame) -> dict:
    """Contrôle l'unicité et la continuité des séries temporelles."""
    duplicate_keys = (
        observations.groupBy(*BUSINESS_KEY).count()
        .filter(F.col("count") > 1).count()
    )
    coverage = (
        observations.groupBy("zone_id", "data_type", "source_model")
        .agg(
            F.count("*").alias("total_observations"),
            F.countDistinct("valid_time_utc").alias("distinct_hours"),
            F.min("valid_time_utc").alias("first_hour"),
            F.max("valid_time_utc").alias("last_hour"),
        )
        .withColumn(
            "expected_hours",
            ((F.col("last_hour").cast("long")
              - F.col("first_hour").cast("long")) / 3600 + 1).cast("long"),
        )
        .withColumn("missing_hours", F.col("expected_hours") - F.col("distinct_hours"))
    )
    coverage_rows = [
        row.asDict() for row in coverage.orderBy(
            "zone_id", "data_type", "source_model"
        ).collect()
    ]
    missing_hours = sum(row["missing_hours"] for row in coverage_rows)
    observed_zones = {row["zone_id"] for row in coverage_rows}
    expected_zones = {zone.zone_id for zone in load_zones()}
    missing_zones = sorted(expected_zones - observed_zones)
    result = {
        "duplicate_keys": duplicate_keys,
        "missing_hours": missing_hours,
        "zones_covered": len(observed_zones),
        "zones_expected": len(expected_zones),
        "missing_zones": missing_zones,
        "coverage_by_zone": coverage_rows,
        "success": duplicate_keys == 0 and missing_hours == 0 and not missing_zones,
    }
    print(f"[{JOB_NAME}] Couverture temporelle")
    print(f"Clés dupliquées : {duplicate_keys}")
    print(f"Heures manquantes : {missing_hours}")
    print(f"Zones couvertes : {len(observed_zones)}/{len(expected_zones)}")
    print(f"Zones manquantes : {missing_zones}")
    print(f"Validation réussie : {result['success']}")
    return result
# ============================================================
# 16. Exécution du pipeline historique
# ============================================================

def run(
    spark: SparkSession,
    bronze_table: str,
    silver_table: str = SILVER_TABLE,
) -> dict:
    """Exécute le pipeline historique Bronze vers Silver."""

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    cached = []

    try:
        # 1. Lecture Bronze.
        bronze = read_bronze(spark, bronze_table)

        bronze_count = bronze.count()

        print(f"[{JOB_NAME}] Blocs Bronze : {bronze_count}")

        if bronze_count == 0:
            raise RuntimeError("La table Bronze est vide")

        # 2. Parsing et validation structurelle.
        parsed = parse_payloads(bronze)

        validated = validate_structure(parsed).persist()
        cached.append(validated)

        valid_blocks, rejected_blocks = split_valid_blocks(
            validated
        )

        valid_block_count = valid_blocks.count()

        # 3. Transformation horaire.
        hourly = flatten_hourly(valid_blocks)

        # 4. Validation des observations.
        checked = validate_observations(hourly).persist()
        cached.append(checked)

        valid_rows, rejected_rows = split_valid_observations(
            checked
        )

        valid_count = valid_rows.count()

        # 5. Gestion de la quarantaine.
        quarantine_stats = quarantine_rejections(
            rejected_blocks,
            rejected_rows,
        )

        if valid_count == 0:
            raise RuntimeError("Aucune observation valide")

        # 6. Déduplication.
        deduplicated = deduplicate_observations(
            valid_rows
        ).persist()

        cached.append(deduplicated)

        final_count = deduplicated.count()

        duplicates_removed = valid_count - final_count

        # 7. Contrôle de couverture temporelle.
        coverage = check_temporal_coverage(deduplicated)

        # Vérification de la période complète du projet.
        period_complete = all(
            str(row["first_hour"]) == "2021-01-01 00:00:00"
            and str(row["last_hour"]) == "2025-12-31 23:00:00"
            and row["distinct_hours"] == 43824
            for row in coverage["coverage_by_zone"]
        )

        coverage["period_complete"] = period_complete

        coverage["success"] = (
            coverage["success"]
            and period_complete
        )

        # 8. Validation Great Expectations.
        quality_report = run_quality_checks(deduplicated)

        # 9. Compteurs du pipeline.
        counters = {
            "bronze_blocks": bronze_count,
            "valid_blocks": valid_block_count,
            "rejected_blocks": quarantine_stats[
                "rejected_blocks"
            ],
            "hourly_observations": (
                valid_count
                + quarantine_stats["rejected_rows"]
            ),
            "valid_observations": valid_count,
            "rejected_observations": quarantine_stats[
                "rejected_rows"
            ],
            "duplicates_removed": duplicates_removed,
            "final_observations": final_count,
            "temporal_coverage": coverage,
        }

        # 10. Décision de publication.
        if (
            not quality_report.get("success")
            or not coverage["success"]
        ):
            counters["publication_status"] = "blocked"

            save_quality_report(
                spark,
                quality_report,
                counters,
            )

            raise RuntimeError(
                "Publication Silver bloquée : "
                "contrôles de qualité non satisfaits"
            )

        # 11. Écriture Silver.
        processed_count = write_silver(
            deduplicated,
            silver_table,
        )

        counters["silver_rows_processed"] = processed_count
        counters["publication_status"] = "success"

        # 12. Sauvegarde du rapport.
        report_path = save_quality_report(
            spark,
            quality_report,
            counters,
        )

        counters["report_path"] = report_path

        print(f"[{JOB_NAME}] Pipeline terminé avec succès")

        print(
            json.dumps(
                counters,
                indent=2,
                ensure_ascii=False,
                default=str,
            )
        )

        return counters

    finally:
        for dataframe in reversed(cached):
            dataframe.unpersist()
# ============================================================
# 17. Point d'entrée du programme
# ============================================================

def main() -> int:
    """Point d'entrée du job Spark batch."""

    parser = argparse.ArgumentParser(
        description="Pipeline météo historique Bronze vers Silver"
    )

    parser.add_argument(
        "--bronze-table",
        default="s3a://bronze/meteo_archive_raw",
        help="Chemin de la table Bronze historique",
    )

    parser.add_argument(
        "--silver-table",
        default=SILVER_TABLE,
        help="Chemin de la table Silver historique",
    )

    args = parser.parse_args()

    spark = get_spark(JOB_NAME)

    try:
        run(
            spark=spark,
            bronze_table=args.bronze_table,
            silver_table=args.silver_table,
        )

        return 0

    except Exception as error:
        print(
            f"[{JOB_NAME}] ERREUR : {error}",
            file=sys.stderr,
        )

        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())