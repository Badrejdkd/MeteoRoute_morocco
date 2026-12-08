"""Tests sans Spark actif ni stockage du précontrôle R3.7-C."""
import pytest
pytest.importorskip("pyspark")
pytest.importorskip("delta")
from pyspark.sql import types as T
from tests.integration.check_r37c_r2_readonly import (SCHEMAS, TABLES, check_schema,
    require_delta_logs, validate_s3a_uri, inspect_meteo, inspect_spatial)
from pyspark.sql import functions as F


def test_uri_requires_explicit_s3a_table_path():
    assert validate_s3a_uri("s3a://silver/meteo_hourly") == ("silver", "meteo_hourly")
    for uri in ("file:///tmp/data", "s3a://silver/", "s3a://silver/table?x=1"):
        with pytest.raises(ValueError):
            validate_s3a_uri(uri)


def test_schema_checks_column_presence_and_types():
    schema = T.StructType([T.StructField(name, cls(), True) for name, cls in SCHEMAS["meteo"].items()])
    check_schema("meteo", schema)
    with pytest.raises(ValueError, match="colonnes absentes"):
        check_schema("meteo", T.StructType(schema.fields[1:]))
    invalid = T.StructType([T.StructField(f.name, T.StringType() if f.name == "valid_time_utc" else f.dataType)
                            for f in schema.fields])
    with pytest.raises(ValueError, match="types="):
        check_schema("meteo", invalid)


def test_preflight_only_lists_and_reports_all_missing():
    class Client:
        def __init__(self):
            self.calls = []
        def list_objects_v2(self, **kwargs):
            self.calls.append(kwargs)
            return {"KeyCount": 1 if kwargs["Bucket"] == "gold" else 0}
    client = Client()
    with pytest.raises(ValueError, match="meteo.*roads.*buffers"):
        require_delta_logs(TABLES, client)
    assert len(client.calls) == 4
    assert all(call["Prefix"].endswith("/_delta_log/") for call in client.calls)


def test_spark_missing_years_and_spatial_orphans(spark):
    weather = spark.sql("""SELECT 'CAS' zone_id, timestamp'2023-01-01 00:00:00' valid_time_utc,
        timestamp'2026-01-01 00:00:00' fetched_at_utc, 'historical' data_type, 'best_match' source_model,
        CAST(15 AS DOUBLE) temperature_c, CAST(50 AS DOUBLE) relative_humidity_pct,
        CAST(0 AS DOUBLE) precipitation_mm, CAST(10 AS DOUBLE) wind_speed_kmh,
        CAST(20 AS DOUBLE) wind_gusts_kmh, 'valid' quality_status,
        repeat('a',64) payload_sha256, 'landing/example' landing_object""")
    with pytest.raises(ValueError, match="Couverture R2 incomplète"):
        inspect_meteo(weather, "best_match", {"CAS"})
    roads = spark.sql("""SELECT repeat('a',64) snapshot_sha256, date'2026-01-01' snapshot_date,
        'road-1' road_segment_id, 'valid' quality_status, 'EPSG:4326' geometry_crs,
        repeat('b',64) geometry_sha256, 'https://example.test' source_url, 'ODbL' license""")
    buffers = spark.sql("""SELECT 'CAS' zone_id, CAST(10 AS DOUBLE) buffer_radius_km,
        'valid' quality_status, 'EPSG:4326' geometry_crs""")
    bridge = spark.sql("""SELECT 'CAS' zone_id, CAST(10 AS DOUBLE) buffer_radius_km,
        repeat('a',64) snapshot_sha256, date'2026-01-01' snapshot_date, 'road-1' road_segment_id,
        CAST(30 AS DOUBLE) intersection_length_m, CAST(0.5 AS DOUBLE) coverage_ratio,
        'valid' quality_status, 'EPSG:4326' geometry_crs, 'ODbL' license, 'OSM' attribution""")
    inspect_spatial(roads, buffers, bridge, {"CAS"})
    with pytest.raises(ValueError, match="segments absents"):
        inspect_spatial(roads, buffers, bridge.withColumn("road_segment_id", F.lit("missing")), {"CAS"})
