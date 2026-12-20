"""Construction du fait horaire depuis les tables météo Silver R2."""
import argparse

from pyspark.sql import functions as F

from common.spark_session import get_spark
from analytics.gold_utils import merge_delta, set_utc, validate_keys

ARCHIVE_TABLE = "s3a://silver/meteo_hourly"
FORECAST_TABLE = "s3a://silver/meteo_forecast"
FACT_TABLE = "s3a://gold/fact_meteo_hourly"
ZONE_TABLE = "s3a://gold/dim_zone"
DATE_TABLE = "s3a://gold/dim_date"
BASE_KEY = ["zone_id", "valid_time_utc", "data_type", "source_model"]
FORECAST_KEY = BASE_KEY + ["fetched_at_utc", "observation_type"]
WEATHER = ["temperature_c", "relative_humidity_pct", "precipitation_mm", "weather_code", "wind_speed_kmh", "wind_gusts_kmh"]
FORECAST_ONLY = {"observation_type": "string", "temporal_type": "string",
                 "interval_seconds": "int", "lead_time_hours": "double",
                 "collector": "string", "kafka_topic": "string",
                 "kafka_partition": "int", "kafka_offset": "bigint",
                 "bronze_ingested_at_utc": "timestamp"}


def build_fact(archive, forecast=None):
    """Conserver les clés et toutes les colonnes de provenance Silver."""
    historical = archive.filter(F.col("data_type") == "historical")
    # Une valeur inattendue ou nulle ne doit jamais disparaître silencieusement.
    if archive.filter(~F.coalesce(F.col("data_type") == "historical", F.lit(False))).limit(1).count():
        raise ValueError("Type inattendu dans meteo_hourly")
    validate_keys(historical, BASE_KEY)
    # Le schéma reste stable même si le premier chargement est historique seul.
    for name, dtype in FORECAST_ONLY.items():
        historical = historical.withColumn(name, F.lit(None).cast(dtype))
    if forecast is not None:
        future = forecast.filter((F.col("data_type") == "forecast") &
                                 (F.col("temporal_type") == "future_forecast") &
                                 (F.col("observation_type") == "hourly"))
        validate_keys(future, FORECAST_KEY)
        historical = historical.unionByName(future, allowMissingColumns=True)
    if not historical.limit(1).count():
        raise ValueError("Aucun fait météo à publier")
    critical = ["fetched_at_utc", "quality_status", *WEATHER]
    invalid = F.col("quality_status").isNull() | (F.col("quality_status") != "valid")
    for col in critical:
        invalid = invalid | F.col(col).isNull()
    invalid = invalid | (F.col("valid_time_utc") != F.date_trunc("hour", F.col("valid_time_utc")))
    if historical.filter(invalid).limit(1).count():
        raise ValueError("Fait météo invalide : valeurs critiques ou grain horaire")
    return (historical.withColumn("date_key", F.to_date("valid_time_utc"))
            .withColumn("gold_ingested_at_utc", F.current_timestamp())
            .withColumn("gold_job", F.lit("build_facts")))


def resolve_forecast_table(spark, forecast_table, optional=False):
    """Avec optional, une table Forecast absente laisse Gold sur l'historique seul (voie batch)."""
    if not forecast_table or not optional:
        return forecast_table
    from delta.tables import DeltaTable
    if DeltaTable.isDeltaTable(spark, forecast_table):
        return forecast_table
    print(f"Forecast absent ({forecast_table}) : publication Gold sur l'historique seul", flush=True)
    return None


def run(spark, archive_table=ARCHIVE_TABLE, forecast_table=None, fact_table=FACT_TABLE,
        zone_table=ZONE_TABLE, date_table=DATE_TABLE, forecast_optional=False):
    set_utc(spark)
    forecast_table = resolve_forecast_table(spark, forecast_table, forecast_optional)
    archive = spark.read.format("delta").load(archive_table)
    forecast = spark.read.format("delta").load(forecast_table) if forecast_table else None
    fact = build_fact(archive, forecast)
    zones = spark.read.format("delta").load(zone_table)
    dates = spark.read.format("delta").load(date_table)
    if fact.join(zones.select("zone_id"), "zone_id", "left_anti").limit(1).count():
        raise ValueError("Zone du fait absente de dim_zone")
    if fact.join(dates.select("date_key"), "date_key", "left_anti").limit(1).count():
        raise ValueError("Date du fait absente de dim_date")
    condition = " AND ".join(f"target.{k} = source.{k}" for k in BASE_KEY)
    condition += (" AND (source.data_type = 'historical' OR "
                  "(target.fetched_at_utc = source.fetched_at_utc AND "
                  "target.observation_type = source.observation_type))")
    merge_delta(fact, fact_table, condition)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive-table", default=ARCHIVE_TABLE)
    parser.add_argument("--forecast-table", default=None, help=f"Activer les prévisions futures, p. ex. {FORECAST_TABLE}")
    parser.add_argument("--forecast-optional", action="store_true",
                        help="Ignorer --forecast-table si la table n'existe pas encore (streaming non démarré)")
    parser.add_argument("--fact-table", default=FACT_TABLE)
    parser.add_argument("--zone-table", default=ZONE_TABLE)
    parser.add_argument("--date-table", default=DATE_TABLE)
    args = parser.parse_args()
    spark = get_spark("build_facts")
    try:
        run(spark, args.archive_table, args.forecast_table, args.fact_table, args.zone_table, args.date_table,
            forecast_optional=args.forecast_optional)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
