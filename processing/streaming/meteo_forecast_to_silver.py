"""Pipeline Silver des prévisions météorologiques.

Entrée : s3a://bronze/meteo_forecast_raw
Sortie : s3a://silver/meteo_forecast

Traitement Spark Structured Streaming :
- Parsing et normalisation des données Open-Meteo.
- Validation et contrôle qualité.
- Conservation des révisions des prévisions.
- Gestion des rejets en quarantaine.
- Écriture idempotente dans Delta Lake.
"""

from __future__ import annotations

import argparse
import sys
import json
import math
import time

from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from delta.tables import DeltaTable

from common import settings
from common.spark_session import get_spark, table_exists
from common.zones import load_zones

from quality.meteo_expectations import validate_meteo_dataframe
from quality.quarantine import write_quarantine


JOB_NAME = "meteo_forecast_to_silver"

BRONZE_TABLE = "s3a://bronze/meteo_forecast_raw"
SILVER_TABLE = "s3a://silver/meteo_forecast"

QUARANTINE_TABLE = "s3a://quarantine/meteo_forecast"
QUARANTINE_BLOCKS = f"{QUARANTINE_TABLE}/blocks"
QUARANTINE_ROWS = f"{QUARANTINE_TABLE}/rows"

CHECKPOINT_PATH = "s3a://silver/_checkpoints/meteo_forecast"

REPORT_ROOT = "s3a://silver/_reports/meteo_forecast"

FORECAST_BUSINESS_KEY = [
    "zone_id",
    "valid_time_utc",
    "data_type",
    "source_model",
    "fetched_at_utc",
    "observation_type",
]
HOURLY_SCHEMA = T.StructType([
    T.StructField("time", T.ArrayType(T.StringType())),
    T.StructField("temperature_2m", T.ArrayType(T.DoubleType())),
    T.StructField("relative_humidity_2m", T.ArrayType(T.DoubleType())),
    T.StructField("precipitation", T.ArrayType(T.DoubleType())),
    T.StructField("weather_code", T.ArrayType(T.IntegerType())),
    T.StructField("wind_speed_10m", T.ArrayType(T.DoubleType())),
    T.StructField("wind_gusts_10m", T.ArrayType(T.DoubleType())),
])
CURRENT_SCHEMA = T.StructType([
    T.StructField("time", T.StringType()),
    T.StructField("interval", T.IntegerType()),
    T.StructField("temperature_2m", T.DoubleType()),
    T.StructField("relative_humidity_2m", T.DoubleType()),
    T.StructField("precipitation", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()),
    T.StructField("wind_speed_10m", T.DoubleType()),
    T.StructField("wind_gusts_10m", T.DoubleType()),
])
FORECAST_SCHEMA = T.StructType([
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("timezone", T.StringType()),
    T.StructField("utc_offset_seconds", T.IntegerType()),

    T.StructField(
        "hourly_units",
        T.MapType(T.StringType(), T.StringType())
    ),

    T.StructField(
        "current_units",
        T.MapType(T.StringType(), T.StringType())
    ),

    T.StructField("hourly", HOURLY_SCHEMA),
    T.StructField("current", CURRENT_SCHEMA),
    T.StructField("_corrupt_record", T.StringType()),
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
def parse_payloads(bronze: DataFrame) -> DataFrame:
    """Convertit le JSON brut en structure Spark."""

    return bronze.withColumn(
        "parsed_json",
        F.from_json(
            F.col("payload_json"),
            FORECAST_SCHEMA,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record",
            }
        )
    )
def validate_structure(parsed: DataFrame) -> DataFrame:
    """Vérifie la conformité des messages Forecast."""

    hourly = F.col("parsed_json.hourly")
    current = F.col("parsed_json.current")

    time_array = hourly.getField("time")

    arrays_valid = (
        time_array.isNotNull()
        & (F.size(time_array) > 0)
    )

    for field in HOURLY_FIELDS:
        if field == "time":
            continue

        array = hourly.getField(field)

        arrays_valid = (
            arrays_valid
            & array.isNotNull()
            & (F.size(array) == F.size(time_array))
        )

    hourly_units_valid = F.lit(True)
    current_units_valid = F.lit(True)

    for field, unit in EXPECTED_UNITS.items():

        hourly_units_valid = (
            hourly_units_valid
            & (
                F.col("parsed_json.hourly_units").getItem(field)
                == F.lit(unit)
            )
        )

        current_units_valid = (
            current_units_valid
            & (
                F.col("parsed_json.current_units").getItem(field)
                == F.lit(unit)
            )
        )

    metadata_valid = (
        F.col("zone_id").isNotNull()
        & (F.trim(F.col("zone_id")) != "")
        & F.col("source_model").isNotNull()
        & (F.trim(F.col("source_model")) != "")
        & F.col("fetched_at_utc").isNotNull()
    )

    checksum_valid = (
        F.sha2(F.col("payload_json"), 256)
        == F.col("payload_sha256")
    )

    timezone_valid = (
        F.col("parsed_json.timezone").isin("GMT", "UTC")
        & (F.col("parsed_json.utc_offset_seconds") == 0)
    )

    return parsed.withColumn(
        "rejection_reason",

        F.when(
            F.col("payload_json").isNull()
            | F.col("payload_json").rlike(r"^\s*(null)?\s*$")
            | F.col("parsed_json").isNull()
            | F.col("parsed_json._corrupt_record").isNotNull(),
            F.lit("INVALID_JSON")
        )
        .when(
            ~F.coalesce(metadata_valid, F.lit(False)),
            F.lit("INVALID_METADATA")
        )
        .when(
            ~F.coalesce(checksum_valid, F.lit(False)),
            F.lit("INVALID_CHECKSUM")
        )
        .when(
            ~F.coalesce(
                F.col("data_type") == "forecast",
                F.lit(False)
            ),
            F.lit("UNSUPPORTED_DATA_TYPE")
        )
        .when(
            ~F.coalesce(
                F.col("http_status") == 200,
                F.lit(False)
            ),
            F.lit("INVALID_HTTP_STATUS")
        )
        .when(
            ~F.coalesce(timezone_valid, F.lit(False)),
            F.lit("INVALID_TIMEZONE")
        )
        .when(
            hourly.isNull(),
            F.lit("MISSING_HOURLY_BLOCK")
        )
        .when(
            current.isNull(),
            F.lit("MISSING_CURRENT_BLOCK")
        )
        .when(
            ~F.coalesce(arrays_valid, F.lit(False)),
            F.lit("INCONSISTENT_ARRAY_LENGTH")
        )
        .when(
            ~F.coalesce(hourly_units_valid, F.lit(False)),
            F.lit("INVALID_HOURLY_UNITS")
        )
        .when(
            ~F.coalesce(current_units_valid, F.lit(False)),
            F.lit("INVALID_CURRENT_UNITS")
        )
        .otherwise(F.lit(None).cast("string"))
    )
def split_valid_blocks(
    validated: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Sépare les messages valides des messages rejetés."""

    valid = validated.filter(
        F.col("rejection_reason").isNull()
    )

    rejected = validated.filter(
        F.col("rejection_reason").isNotNull()
    )

    return valid, rejected
METADATA_COLUMNS = [
    "zone_id",
    "data_type",
    "source_model",
    "fetched_at_utc",
    "collector",
    "payload_sha256",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "bronze_ingested_at_utc",
]
def flatten_hourly(valid_blocks: DataFrame) -> DataFrame:
    """Transforme les tableaux hourly en lignes."""

    hourly = F.col("parsed_json.hourly")

    return (
        valid_blocks.select(
            *METADATA_COLUMNS,

            F.inline(
                F.arrays_zip(
                    hourly.getField("time").alias("time"),

                    hourly.getField("temperature_2m")
                    .alias("temperature_c"),

                    hourly.getField("relative_humidity_2m")
                    .alias("relative_humidity_pct"),

                    hourly.getField("precipitation")
                    .alias("precipitation_mm"),

                    hourly.getField("weather_code")
                    .alias("weather_code"),

                    hourly.getField("wind_speed_10m")
                    .alias("wind_speed_kmh"),

                    hourly.getField("wind_gusts_10m")
                    .alias("wind_gusts_kmh"),
                )
            )
        )
        .withColumn(
            "valid_time_utc",
            F.expr("try_cast(time AS TIMESTAMP)")
        )
        .drop("time")
        .withColumn(
            "observation_type",
            F.lit("hourly")
        )
        .withColumn(
            "interval_seconds",
            F.lit(3600)
        )
    )
def flatten_current(valid_blocks: DataFrame) -> DataFrame:
    """Extrait les observations météorologiques courantes."""

    current = F.col("parsed_json.current")

    return (
        valid_blocks.select(
            *METADATA_COLUMNS,

            current.getField("time").alias("time"),

            current.getField("temperature_2m")
            .alias("temperature_c"),

            current.getField("relative_humidity_2m")
            .alias("relative_humidity_pct"),

            current.getField("precipitation")
            .alias("precipitation_mm"),

            current.getField("weather_code")
            .alias("weather_code"),

            current.getField("wind_speed_10m")
            .alias("wind_speed_kmh"),

            current.getField("wind_gusts_10m")
            .alias("wind_gusts_kmh"),

            current.getField("interval")
            .alias("interval_seconds"),
        )
        .withColumn(
            "valid_time_utc",
            F.expr("try_cast(time AS TIMESTAMP)")
        )
        .drop("time")
        .withColumn(
            "observation_type",
            F.lit("current")
        )
    )
def flatten_observations(
    valid_blocks: DataFrame
) -> DataFrame:
    """Fusionne hourly et current et classe les observations."""

    hourly = flatten_hourly(valid_blocks)
    current = flatten_current(valid_blocks)

    return (
        hourly.unionByName(current)

        .withColumn(
            "temporal_type",

            F.when(
                F.col("observation_type") == "current",
                F.lit("current")
            )
            .when(
                F.col("valid_time_utc").isNull(),
                F.lit("unknown")
            )
            .when(
                F.col("valid_time_utc")
                > F.col("fetched_at_utc"),
                F.lit("future_forecast")
            )
            .otherwise(
                F.lit("past_hourly")
            )
        )

        .withColumn(
            "lead_time_hours",
            (
                F.col("valid_time_utc").cast("long")
                - F.col("fetched_at_utc").cast("long")
            ) / 3600.0
        )

        .withColumn(
            "silver_ingested_at_utc",
            F.current_timestamp()
        )

        .withColumn(
            "silver_job",
            F.lit(JOB_NAME)
        )
    )
WEATHER_COLUMNS = [
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "weather_code",
    "wind_speed_kmh",
    "wind_gusts_kmh",
]
def validate_observations(
    observations: DataFrame
) -> DataFrame:
    """Valide les observations météorologiques Forecast."""

    known_zones = [
        zone.zone_id for zone in load_zones()
    ]

    missing_weather = F.lit(False)
    invalid_numeric = F.lit(False)

    for column in WEATHER_COLUMNS:

        missing_weather = (
            missing_weather
            | F.col(column).isNull()
        )

        invalid_numeric = (
            invalid_numeric
            | F.isnan(F.col(column).cast("double"))
            | (
                F.abs(F.col(column).cast("double"))
                == float("inf")
            )
        )

    metadata_valid = (
        F.col("zone_id").isNotNull()
        & (F.trim(F.col("zone_id")) != "")
        & F.col("source_model").isNotNull()
        & (F.trim(F.col("source_model")) != "")
        & F.col("fetched_at_utc").isNotNull()
    )

    hourly_alignment_invalid = (
        (F.col("observation_type") == "hourly")
        & (
            F.col("valid_time_utc")
            != F.date_trunc("hour", F.col("valid_time_utc"))
        )
    )

    interval_valid = (
        (
            (F.col("observation_type") == "hourly")
            & (F.col("interval_seconds") == 3600)
        )
        |
        (
            (F.col("observation_type") == "current")
            & (F.col("interval_seconds") > 0)
        )
    )

    checked = observations.withColumn(
        "rejection_reason",

        F.when(
            ~F.coalesce(metadata_valid, F.lit(False)),
            F.lit("INVALID_METADATA")
        )
        .when(
            F.col("valid_time_utc").isNull(),
            F.lit("INVALID_TIMESTAMP")
        )
        .when(
            ~F.col("zone_id").isin(known_zones),
            F.lit("UNKNOWN_ZONE")
        )
        .when(
            ~F.coalesce(
                F.col("observation_type").isin(
                    "hourly", "current"
                ),
                F.lit(False)
            ),
            F.lit("INVALID_OBSERVATION_TYPE")
        )
        .when(
            hourly_alignment_invalid,
            F.lit("INVALID_HOURLY_ALIGNMENT")
        )
        .when(
            ~F.coalesce(interval_valid, F.lit(False)),
            F.lit("INVALID_INTERVAL")
        )
        .when(
            (
                F.col("observation_type") == "current"
            )
            & (
                F.col("valid_time_utc")
                > F.col("fetched_at_utc")
            ),
            F.lit("INVALID_CURRENT_TIMESTAMP")
        )
        .when(
            missing_weather,
            F.lit("MISSING_WEATHER_VALUE")
        )
        .when(
            invalid_numeric,
            F.lit("INVALID_NUMERIC_VALUE")
        )
        .when(
            ~F.col("relative_humidity_pct").between(0, 100),
            F.lit("INVALID_HUMIDITY")
        )
        .when(
            F.col("precipitation_mm") < 0,
            F.lit("NEGATIVE_PRECIPITATION")
        )
        .when(
            F.col("wind_speed_kmh") < 0,
            F.lit("NEGATIVE_WIND_SPEED")
        )
        .when(
            F.col("wind_gusts_kmh") < 0,
            F.lit("NEGATIVE_WIND_GUSTS")
        )
        .otherwise(F.lit(None).cast("string"))
    )

    return checked.withColumn(
        "quality_status",

        F.when(
            F.col("rejection_reason").isNull(),
            F.lit("valid")
        ).otherwise(F.lit("invalid"))
    )
def split_valid_observations(
    checked: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Sépare les observations selon leur qualité."""

    valid = checked.filter(
        F.col("quality_status") == "valid"
    )

    rejected = checked.filter(
        F.col("quality_status") == "invalid"
    )

    return valid, rejected
def run_quality_checks(valid_observations: DataFrame) -> dict:
    """Exécute les contrôles Great Expectations."""

    report = validate_meteo_dataframe(valid_observations)

    statistics = report.get("statistics", {})

    print(f"[{JOB_NAME}] Great Expectations")
    print(f"Success : {report.get('success')}")
    print(f"Evaluated : {statistics.get('evaluated_expectations')}")
    print(f"Successful : {statistics.get('successful_expectations')}")
    print(f"Unsuccessful : {statistics.get('unsuccessful_expectations')}")
    print(f"Success percent : {statistics.get('success_percent')}")

    return report
def quarantine_rejections(
    rejected_blocks: DataFrame,
    rejected_rows: DataFrame
) -> dict:
    """Enregistre les messages et observations rejetés."""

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
def deduplicate_observations(
    observations: DataFrame
) -> DataFrame:
    """Supprime les doublons sans perdre les révisions."""

    window = (
        Window
        .partitionBy(*FORECAST_BUSINESS_KEY)
        .orderBy(
            F.col("payload_sha256").desc_nulls_last(),
            F.col("kafka_topic").desc_nulls_last(),
            F.col("kafka_partition").desc_nulls_last(),
            F.col("kafka_offset").desc_nulls_last(),
        )
    )

    return (
        observations
        .withColumn(
            "_row_number",
            F.row_number().over(window)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )
SILVER_COLUMNS = [
    "zone_id",
    "valid_time_utc",
    "fetched_at_utc",
    "data_type",
    "source_model",
    "observation_type",
    "temporal_type",
    "interval_seconds",
    "lead_time_hours",
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "weather_code",
    "wind_speed_kmh",
    "wind_gusts_kmh",
    "quality_status",
    "collector",
    "payload_sha256",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "bronze_ingested_at_utc",
    "silver_ingested_at_utc",
    "silver_job",
]
def write_silver(
    observations: DataFrame,
    table: str = SILVER_TABLE
) -> int:
    """Écrit les observations Forecast dans Delta Lake."""

    spark = observations.sparkSession

    source = observations.select(*SILVER_COLUMNS)

    count = source.count()

    if count == 0:
        print(f"[{JOB_NAME}] Aucune observation à écrire")
        return 0

    if not table_exists(spark, table, "delta"):

        (
            source.write
            .format("delta")
            .mode("errorifexists")
            .save(table)
        )

        print(
            f"[{JOB_NAME}] Table Silver créée : {table}"
        )

    else:

        target = DeltaTable.forPath(spark, table)

        merge_condition = " AND ".join(
            f"target.{column} = source.{column}"
            for column in FORECAST_BUSINESS_KEY
        )

        update_condition = """
            named_struct(
                'hash', source.payload_sha256,
                'topic', source.kafka_topic,
                'partition', source.kafka_partition,
                'offset', source.kafka_offset
            )
            >
            named_struct(
                'hash', target.payload_sha256,
                'topic', target.kafka_topic,
                'partition', target.kafka_partition,
                'offset', target.kafka_offset
            )
        """

        (
            target.alias("target")
            .merge(
                source.alias("source"),
                merge_condition
            )
            .whenMatchedUpdateAll(
                condition=update_condition
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"[{JOB_NAME}] MERGE terminé : {table}")

    print(
        f"[{JOB_NAME}] {count} observation(s) traitée(s)"
    )

    return count
def save_quality_report(
    spark: SparkSession,
    report: dict,
    counters: dict,
    batch_id: int,
    silver_table: str = SILVER_TABLE,
    report_root: str = REPORT_ROOT,
) -> str:
    """Enregistre le rapport qualité Forecast dans MinIO."""

    now = datetime.now(timezone.utc)

    timestamp = now.strftime("%Y%m%dT%H%M%SZ")

    report_id = uuid4().hex[:8]

    filename = (
        f"quality_batch_{batch_id}_"
        f"{timestamp}_{report_id}.json"
    )

    report_path = f"{report_root}/{filename}"

    payload = {
        "job_name": JOB_NAME,
        "batch_id": batch_id,
        "generated_at_utc": now.isoformat(),
        "silver_table": silver_table,
        "business_key": FORECAST_BUSINESS_KEY,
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

    jvm = spark._jvm

    hadoop_conf = (
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    path = jvm.org.apache.hadoop.fs.Path(report_path)

    filesystem = path.getFileSystem(hadoop_conf)

    filesystem.mkdirs(path.getParent())

    stream = filesystem.create(path, False)

    try:
        stream.write(
            bytearray(content.encode("utf-8"))
        )
    finally:
        stream.close()

    print(
        f"[{JOB_NAME}] Rapport qualité : {report_path}"
    )

    return report_path
def process_batch(
    batch_df: DataFrame,
    batch_id: int,
    silver_table: str = SILVER_TABLE,
) -> dict:
    """Traite un micro-batch Bronze Forecast vers Silver."""

    spark = batch_df.sparkSession

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    cached = []

    print(f"\n[{JOB_NAME}] Micro-batch {batch_id}")

    try:

        # 1. Lecture du micro-batch Bronze

        bronze = batch_df.persist()
        cached.append(bronze)

        bronze_count = bronze.count()

        if bronze_count == 0:
            print(f"[{JOB_NAME}] Micro-batch vide")

            return {
                "batch_id": batch_id,
                "bronze_blocks": 0,
                "publication_status": "empty",
            }

        # 2. Parsing et validation structurelle

        parsed = parse_payloads(bronze)

        validated = validate_structure(parsed).persist()
        cached.append(validated)

        valid_blocks, rejected_blocks = (
            split_valid_blocks(validated)
        )

        valid_block_count = valid_blocks.count()
        rejected_block_count = rejected_blocks.count()

        # 3. Extraction des observations

        observations = flatten_observations(valid_blocks)

        # 4. Validation individuelle

        checked = validate_observations(
            observations
        ).persist()

        cached.append(checked)

        valid_rows, rejected_rows = (
            split_valid_observations(checked)
        )

        observation_count = checked.count()
        valid_row_count = valid_rows.count()
        rejected_row_count = rejected_rows.count()

        # 5. Quarantaine

        quarantine_rejections(
            rejected_blocks,
            rejected_rows,
        )

        # 6. Déduplication

        final_observations = (
            deduplicate_observations(valid_rows)
            .persist()
        )

        cached.append(final_observations)

        final_count = final_observations.count()

        # 7. Statistiques du micro-batch

        temporal_counts = {
            row["temporal_type"]: row["count"]
            for row in (
                final_observations
                .groupBy("temporal_type")
                .count()
                .collect()
            )
        }

        counters = {
            "batch_id": batch_id,
            "bronze_blocks": bronze_count,
            "valid_blocks": valid_block_count,
            "rejected_blocks": rejected_block_count,
            "total_observations": observation_count,
            "valid_observations": valid_row_count,
            "rejected_observations": rejected_row_count,
            "duplicates_removed": (
                valid_row_count - final_count
            ),
            "final_observations": final_count,
            "temporal_distribution": temporal_counts,
            "zones_covered": (
                final_observations
                .select("zone_id")
                .distinct()
                .count()
            ),
        }

        # 8. Cas sans observation valide

        if final_count == 0:

            counters["publication_status"] = (
                "no_valid_observations"
            )

            counters["silver_rows_processed"] = 0

            report = {
                "success": None,
                "statistics": {},
                "message": (
                    "Great Expectations non exécuté : "
                    "aucune observation valide"
                ),
            }

            counters["report_path"] = save_quality_report(
                spark,
                report,
                counters,
                batch_id,
                silver_table,
            )

            print(json.dumps(counters, indent=2))

            return counters

        # 9. Great Expectations

        report = run_quality_checks(
            final_observations
        )

        if not report.get("success"):

            counters["publication_status"] = "blocked"

            save_quality_report(
                spark,
                report,
                counters,
                batch_id,
                silver_table,
            )

            raise RuntimeError(
                f"Micro-batch {batch_id} : "
                "échec Great Expectations"
            )

        # 10. Écriture dans Silver

        processed_count = write_silver(
            final_observations,
            silver_table,
        )

        counters["silver_rows_processed"] = (
            processed_count
        )

        counters["publication_status"] = "success"

        # 11. Rapport qualité

        report_path = save_quality_report(
            spark,
            report,
            counters,
            batch_id,
            silver_table,
        )

        counters["report_path"] = report_path

        print(json.dumps(
            counters,
            indent=2,
            ensure_ascii=False,
        ))

        return counters

    finally:

        # 12. Libération de la mémoire Spark

        for dataframe in reversed(cached):
            dataframe.unpersist()
def wait_for_bronze_table(
    spark: SparkSession,
    table: str,
    timeout_seconds: float = 300,
    poll_seconds: float = 10,
) -> None:
    """Attend la disponibilité de Bronze sans masquer les exceptions Delta."""
    if not math.isfinite(timeout_seconds) or timeout_seconds < 0:
        raise ValueError("Le délai maximal doit être fini et positif ou nul")
    if not math.isfinite(poll_seconds) or poll_seconds <= 0:
        raise ValueError("L'intervalle doit être fini et strictement positif")

    deadline = time.monotonic() + timeout_seconds
    while True:
        if DeltaTable.isDeltaTable(spark, table):
            print(f"[{JOB_NAME}] Table Bronze disponible : {table}", flush=True)
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Table Bronze indisponible après {timeout_seconds:g} s : {table}")
        delay = min(poll_seconds, remaining)
        print(f"[{JOB_NAME}] Attente Bronze : {table} (nouvel essai dans {delay:g} s)", flush=True)
        time.sleep(delay)


def main() -> int:
    """Lance le pipeline Structured Streaming Forecast."""

    parser = argparse.ArgumentParser(
        description="Pipeline Bronze vers Silver Forecast"
    )

    parser.add_argument(
        "--bronze-table",
        default=BRONZE_TABLE,
    )

    parser.add_argument(
        "--silver-table",
        default=SILVER_TABLE,
    )

    parser.add_argument(
        "--checkpoint",
        default=CHECKPOINT_PATH,
    )

    parser.add_argument(
        "--trigger",
        default="1 minute",
    )

    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Traite les données disponibles puis s'arrête",
    )

    parser.add_argument("--bronze-wait-timeout", type=float, default=300)
    parser.add_argument("--bronze-wait-interval", type=float, default=10)

    args = parser.parse_args()

    spark = get_spark(JOB_NAME)

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    query = None

    try:

        wait_for_bronze_table(
            spark,
            args.bronze_table,
            timeout_seconds=args.bronze_wait_timeout,
            poll_seconds=args.bronze_wait_interval,
        )

        # 1. Lecture continue de Bronze

        bronze_stream = (
            spark.readStream
            .format("delta")
            .load(args.bronze_table)
        )

        # 2. Configuration du streaming

        writer = (
            bronze_stream.writeStream
            .queryName(JOB_NAME)
            .outputMode("append")
            .option(
                "checkpointLocation",
                args.checkpoint
            )
            .foreachBatch(
                lambda batch_df, batch_id: process_batch(
                    batch_df,
                    batch_id,
                    args.silver_table,
                )
            )
        )

        # 3. Choix du mode d'exécution

        if args.available_now:

            writer = writer.trigger(
                availableNow=True
            )

        else:

            writer = writer.trigger(
                processingTime=args.trigger
            )

        print(f"[{JOB_NAME}] Pipeline démarré")
        print(f"Bronze : {args.bronze_table}")
        print(f"Silver : {args.silver_table}")
        print(f"Checkpoint : {args.checkpoint}")

        # 4. Démarrage du streaming

        query = writer.start()

        query.awaitTermination()

        return 0

    except KeyboardInterrupt:

        print(f"[{JOB_NAME}] Arrêt demandé")

        return 0

    except Exception as exc:

        print(
            f"[{JOB_NAME}] Erreur : {exc}",
            file=sys.stderr
        )

        return 1

    finally:

        if query is not None and query.isActive:
            query.stop()

        spark.stop()


if __name__ == "__main__":
    sys.exit(main())