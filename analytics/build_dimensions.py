"""Dimensions des zones du référentiel et dates présentes dans les faits Silver."""
import argparse

from pyspark.sql import functions as F, types as T

from common.spark_session import get_spark
from common.zones import load_zones
from analytics.gold_utils import merge_delta, set_utc, validate_keys
from analytics.build_facts import (ARCHIVE_TABLE, FORECAST_TABLE, ZONE_TABLE, DATE_TABLE, build_fact,
                                   resolve_forecast_table)


def build_zones(spark):
    schema = T.StructType([
        T.StructField("zone_id", T.StringType(), False),
        T.StructField("zone_name", T.StringType(), False),
        T.StructField("latitude", T.DoubleType(), False),
        T.StructField("longitude", T.DoubleType(), False),
        T.StructField("region", T.StringType(), False),
        T.StructField("climate_group", T.StringType(), False),
        T.StructField("pilot", T.BooleanType(), False),
    ])
    rows = [(z.zone_id, z.zone_name, z.latitude, z.longitude, z.region, z.climate_group, z.pilot)
            for z in load_zones()]
    df = spark.createDataFrame(rows, schema)
    validate_keys(df, ["zone_id"])
    return df.withColumn("gold_ingested_at_utc", F.current_timestamp()).withColumn("gold_job", F.lit("build_dimensions"))


def build_dates(fact):
    dates = fact.select("date_key").distinct()
    validate_keys(dates, ["date_key"])
    return (dates.withColumn("year", F.year("date_key"))
            .withColumn("quarter", F.quarter("date_key"))
            .withColumn("month", F.month("date_key"))
            .withColumn("day", F.dayofmonth("date_key"))
            .withColumn("day_of_week", F.dayofweek("date_key"))
            .withColumn("gold_ingested_at_utc", F.current_timestamp())
            .withColumn("gold_job", F.lit("build_dimensions")))


def run(spark, archive_table=ARCHIVE_TABLE, forecast_table=None, zone_table=ZONE_TABLE, date_table=DATE_TABLE,
        forecast_optional=False):
    set_utc(spark)
    forecast_table = resolve_forecast_table(spark, forecast_table, forecast_optional)
    archive = spark.read.format("delta").load(archive_table)
    forecast = spark.read.format("delta").load(forecast_table) if forecast_table else None
    fact = build_fact(archive, forecast)
    zones = build_zones(spark)
    dates = build_dates(fact)
    if fact.join(zones.select("zone_id"), "zone_id", "left_anti").limit(1).count():
        raise ValueError("Zone Silver absente du référentiel")
    merge_delta(zones, zone_table, "target.zone_id = source.zone_id")
    merge_delta(dates, date_table, "target.date_key = source.date_key")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive-table", default=ARCHIVE_TABLE)
    parser.add_argument("--forecast-table", default=None, help=f"Activer les prévisions futures, p. ex. {FORECAST_TABLE}")
    parser.add_argument("--forecast-optional", action="store_true",
                        help="Ignorer --forecast-table si la table n'existe pas encore (streaming non démarré)")
    parser.add_argument("--zone-table", default=ZONE_TABLE)
    parser.add_argument("--date-table", default=DATE_TABLE)
    args = parser.parse_args()
    spark = get_spark("build_dimensions")
    try:
        run(spark, args.archive_table, args.forecast_table, args.zone_table, args.date_table,
            forecast_optional=args.forecast_optional)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
