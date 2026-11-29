"""Tests unitaires R2 : météo historique Bronze vers Silver."""

import json
from datetime import date, datetime, timedelta

import pytest

from pyspark.sql import functions as F
from pyspark.sql import types as T

from processing.batch import meteo_archive_to_silver as job


# ============================================================
# 1. Données synthétiques
# ============================================================

def make_payload():
    start = datetime(2024, 1, 1)

    return {
        "timezone": "GMT",
        "utc_offset_seconds": 0,
        "hourly_units": dict(job.EXPECTED_UNITS),
        "hourly": {
            "time": [
                (start + timedelta(hours=i)).strftime(
                    "%Y-%m-%dT%H:%M"
                )
                for i in range(24)
            ],
            "temperature_2m": [20.0] * 24,
            "relative_humidity_2m": [65.0] * 24,
            "precipitation": [1.5] * 24,
            "weather_code": [3] * 24,
            "wind_speed_10m": [12.0] * 24,
            "wind_gusts_10m": [25.0] * 24,
        },
    }


BRONZE_SCHEMA = T.StructType([
    T.StructField("zone_id", T.StringType()),
    T.StructField("source_model", T.StringType()),
    T.StructField("data_type", T.StringType()),
    T.StructField("start_date", T.DateType()),
    T.StructField("end_date", T.DateType()),
    T.StructField("fetched_at_utc", T.TimestampType()),
    T.StructField("sha256_verified", T.BooleanType()),
    T.StructField("landing_object", T.StringType()),
    T.StructField("payload_sha256", T.StringType()),
    T.StructField("payload_json", T.StringType()),
])


def make_bronze(spark, payload=None, **overrides):
    if payload is None:
        payload = make_payload()

    record = {
        "zone_id": "CAS",
        "source_model": "best_match",
        "data_type": "historical",
        "start_date": date(2024, 1, 1),
        "end_date": date(2024, 1, 1),
        "fetched_at_utc": datetime(2026, 11, 28, 10),
        "sha256_verified": True,
        "landing_object": "landing/test/archive.json",
        "payload_sha256": "a" * 64,
        "payload_json": json.dumps(payload),
    }

    record.update(overrides)

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    return spark.createDataFrame(
        [record],
        schema=BRONZE_SCHEMA,
    )


@pytest.fixture
def hourly(spark):
    bronze = make_bronze(spark)

    parsed = job.parse_payloads(bronze)
    validated = job.validate_structure(parsed)

    valid, _ = job.split_valid_blocks(validated)

    return job.flatten_hourly(valid)


# ============================================================
# 2. Parsing et transformation
# ============================================================

def test_parse_valid_json(spark):
    bronze = make_bronze(spark)

    row = job.parse_payloads(bronze).first()

    assert row["parsed_json"]["timezone"] == "GMT"
    assert len(row["parsed_json"]["hourly"]["time"]) == 24


def test_valid_block_is_accepted(spark):
    bronze = make_bronze(spark)

    validated = job.validate_structure(
        job.parse_payloads(bronze)
    )

    valid, rejected = job.split_valid_blocks(validated)

    assert valid.count() == 1
    assert rejected.count() == 0


def test_flatten_hourly(hourly):
    rows = hourly.orderBy("valid_time_utc").collect()

    assert len(rows) == 24

    first = rows[0]
    last = rows[-1]

    assert first["zone_id"] == "CAS"
    assert first["temperature_c"] == 20.0
    assert first["relative_humidity_pct"] == 65.0
    assert first["precipitation_mm"] == 1.5
    assert first["weather_code"] == 3
    assert first["wind_speed_kmh"] == 12.0
    assert first["wind_gusts_kmh"] == 25.0

    assert first["valid_time_utc"] == datetime(
        2024, 1, 1, 0
    )

    assert last["valid_time_utc"] == datetime(
        2024, 1, 1, 23
    )


# ============================================================
# 3. Validation structurelle
# ============================================================

@pytest.mark.parametrize(
    "case, expected_reason",
    [
        ("invalid_json", "INVALID_JSON"),
        ("checksum", "INVALID_CHECKSUM"),
        ("metadata", "INVALID_METADATA"),
        ("data_type", "INVALID_DATA_TYPE"),
        ("timezone", "INVALID_TIMEZONE"),
        ("array_length", "INCONSISTENT_ARRAY_LENGTH"),
        ("coverage", "INVALID_HOURLY_COVERAGE"),
        ("sequence", "INVALID_HOURLY_SEQUENCE"),
        ("units", "INVALID_UNITS"),
    ],
)
def test_invalid_blocks(spark, case, expected_reason):
    payload = make_payload()
    overrides = {}

    if case == "invalid_json":
        overrides["payload_json"] = "not-json"

    elif case == "checksum":
        overrides["sha256_verified"] = False

    elif case == "metadata":
        overrides["zone_id"] = None

    elif case == "data_type":
        overrides["data_type"] = "forecast"

    elif case == "timezone":
        payload["timezone"] = "Africa/Casablanca"
        payload["utc_offset_seconds"] = 3600

    elif case == "array_length":
        payload["hourly"]["precipitation"].pop()

    elif case == "coverage":
        for values in payload["hourly"].values():
            values.pop()

    elif case == "sequence":
        payload["hourly"]["time"][1] = (
            payload["hourly"]["time"][0]
        )

    elif case == "units":
        payload["hourly_units"]["precipitation"] = "cm"

    bronze = make_bronze(
        spark,
        payload=payload,
        **overrides,
    )

    validated = job.validate_structure(
        job.parse_payloads(bronze)
    )

    valid, rejected = job.split_valid_blocks(validated)

    assert valid.count() == 0

    rows = rejected.collect()

    assert len(rows) == 1
    assert rows[0]["rejection_reason"] == expected_reason


# ============================================================
# 4. Validation des observations
# ============================================================

def test_valid_observations(hourly):
    validated = job.validate_observations(hourly)

    valid, rejected = job.split_valid_observations(
        validated
    )

    assert valid.count() == 24
    assert rejected.count() == 0

    assert valid.select(
        "quality_status"
    ).distinct().first()[0] == "valid"


@pytest.mark.parametrize(
    "column, value, expected_reason",
    [
        (
            "zone_id",
            "UNKNOWN",
            "UNKNOWN_ZONE",
        ),
        (
            "temperature_c",
            None,
            "MISSING_WEATHER_VALUE",
        ),
        (
            "temperature_c",
            float("nan"),
            "INVALID_NUMERIC_VALUE",
        ),
        (
            "temperature_c",
            float("inf"),
            "INVALID_NUMERIC_VALUE",
        ),
        (
            "relative_humidity_pct",
            120.0,
            "INVALID_HUMIDITY",
        ),
        (
            "relative_humidity_pct",
            -5.0,
            "INVALID_HUMIDITY",
        ),
        (
            "precipitation_mm",
            -1.0,
            "NEGATIVE_PRECIPITATION",
        ),
        (
            "wind_speed_kmh",
            -10.0,
            "NEGATIVE_WIND_SPEED",
        ),
        (
            "wind_gusts_kmh",
            -20.0,
            "NEGATIVE_WIND_GUSTS",
        ),
        (
            "valid_time_utc",
            None,
            "INVALID_TIMESTAMP",
        ),
        (
            "valid_time_utc",
            datetime(2024, 1, 1, 0, 30),
            "INVALID_HOURLY_ALIGNMENT",
        ),
    ],
)
def test_invalid_observations(
    hourly,
    column,
    value,
    expected_reason,
):
    invalid = hourly.limit(1).withColumn(
        column,
        F.lit(value).cast(
            hourly.schema[column].dataType
        ),
    )

    validated = job.validate_observations(invalid)

    valid, rejected = job.split_valid_observations(
        validated
    )

    assert valid.count() == 0

    rows = rejected.collect()

    assert len(rows) == 1
    assert rows[0]["quality_status"] == "invalid"
    assert rows[0]["rejection_reason"] == expected_reason


# ============================================================
# 5. Déduplication
# ============================================================

def test_exact_duplicates_are_removed(hourly):
    valid = job.validate_observations(hourly)

    duplicated = valid.unionByName(valid)

    result = job.deduplicate_observations(duplicated)

    assert duplicated.count() == 48
    assert result.count() == 24

    assert result.select(
        *job.BUSINESS_KEY
    ).distinct().count() == 24


def test_latest_collection_is_preserved(hourly):
    original = job.validate_observations(
        hourly.orderBy("valid_time_utc").limit(1)
    )

    newer = (
        original
        .withColumn(
            "fetched_at_utc",
            F.col("fetched_at_utc")
            + F.expr("INTERVAL 1 HOUR"),
        )
        .withColumn(
            "temperature_c",
            F.lit(25.0),
        )
    )

    result = job.deduplicate_observations(
        original.unionByName(newer)
    ).collect()

    assert len(result) == 1
    assert result[0]["temperature_c"] == 25.0

    assert result[0]["fetched_at_utc"] == datetime(
        2026, 11, 28, 11
    )


# ============================================================
# 6. Couverture temporelle
# ============================================================

def test_missing_hour_is_detected(hourly):
    incomplete = hourly.filter(
        F.hour("valid_time_utc") != 12
    )

    report = job.check_temporal_coverage(incomplete)

    assert report["missing_hours"] == 1
    assert report["duplicate_keys"] == 0
    assert report["success"] is False


def test_missing_zones_are_detected(hourly):
    report = job.check_temporal_coverage(hourly)

    assert report["missing_hours"] == 0
    assert report["zones_covered"] == 1
    assert "TNG" in report["missing_zones"]
    assert report["success"] is False


def test_duplicate_keys_are_detected(hourly):
    duplicated = hourly.unionByName(hourly)

    report = job.check_temporal_coverage(duplicated)

    assert report["duplicate_keys"] == 24
    assert report["success"] is False