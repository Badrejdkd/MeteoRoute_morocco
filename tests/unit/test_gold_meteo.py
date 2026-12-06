"""Contrats des transformations Gold, sans Delta ni services externes."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import types as T
from analytics.build_facts import build_fact
from analytics.build_dimensions import build_dates, build_zones


SCHEMA = T.StructType([
    T.StructField("zone_id", T.StringType()), T.StructField("valid_time_utc", T.TimestampType()),
    T.StructField("fetched_at_utc", T.TimestampType()), T.StructField("data_type", T.StringType()),
    T.StructField("source_model", T.StringType()), T.StructField("temperature_c", T.DoubleType()),
    T.StructField("relative_humidity_pct", T.DoubleType()), T.StructField("precipitation_mm", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()), T.StructField("wind_speed_kmh", T.DoubleType()),
    T.StructField("wind_gusts_kmh", T.DoubleType()), T.StructField("quality_status", T.StringType()),
    T.StructField("payload_sha256", T.StringType()), T.StructField("landing_object", T.StringType()),
    T.StructField("silver_ingested_at_utc", T.TimestampType()), T.StructField("silver_job", T.StringType()),
])


def archive(spark, **changes):
    row = dict(zone_id="CAS", valid_time_utc=datetime(2024, 2, 29, 23), fetched_at_utc=datetime(2025, 1, 1),
               data_type="historical", source_model="best_match", temperature_c=20.0,
               relative_humidity_pct=65.0, precipitation_mm=1.0, weather_code=3,
               wind_speed_kmh=12.0, wind_gusts_kmh=25.0, quality_status="valid",
               payload_sha256="hash", landing_object="archive", silver_ingested_at_utc=datetime(2025, 1, 1),
               silver_job="meteo_archive_to_silver")
    row.update(changes)
    return spark.createDataFrame([row], SCHEMA)


def test_dimensions_and_archive_keys(spark):
    fact = build_fact(archive(spark))
    row = fact.first()
    assert (row.zone_id, row.valid_time_utc, row.data_type, row.source_model) == ("CAS", datetime(2024, 2, 29, 23), "historical", "best_match")
    assert row.payload_sha256 == "hash" and row.landing_object == "archive"
    day = build_dates(fact).first()
    assert (str(day.date_key), day.year, day.month, day.day) == ("2024-02-29", 2024, 2, 29)
    zones = build_zones(spark)
    assert zones.filter(zones.zone_id == "CAS").count() == 1
    assert zones.count() == zones.select("zone_id").distinct().count()


def test_rejects_duplicates_null_and_non_hourly(spark):
    row = archive(spark)
    with pytest.raises(ValueError, match="dupliquée"):
        build_fact(row.unionByName(row))
    with pytest.raises(ValueError, match="nulle"):
        build_fact(archive(spark, zone_id=None))
    with pytest.raises(ValueError, match="grain horaire"):
        build_fact(archive(spark, valid_time_utc=datetime(2024, 2, 29, 23, 30)))
    with pytest.raises(ValueError, match="valeurs critiques"):
        build_fact(archive(spark, temperature_c=None))


def test_future_forecast_revisions_remain_distinct(spark):
    base = archive(spark, data_type="forecast", fetched_at_utc=datetime(2024, 2, 29, 20)).drop("landing_object")
    from pyspark.sql import functions as F
    future = (base.withColumn("observation_type", F.lit("hourly"))
              .withColumn("temporal_type", F.lit("future_forecast")))
    revision = future.withColumn("fetched_at_utc", F.lit(datetime(2024, 2, 29, 21)))
    past = future.withColumn("temporal_type", F.lit("past_hourly"))
    fact = build_fact(archive(spark), future.unionByName(revision).unionByName(past))
    assert fact.count() == 3
    assert fact.filter(fact.data_type == "forecast").select("fetched_at_utc").distinct().count() == 2
