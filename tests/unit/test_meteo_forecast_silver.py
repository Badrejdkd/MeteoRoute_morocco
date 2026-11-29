"""Tests unitaires R2 : météo Forecast Bronze vers Silver."""

import hashlib
import json
from datetime import datetime, timedelta

import pytest

from pyspark.sql import functions as F
from pyspark.sql import types as T

from processing.streaming import meteo_forecast_to_silver as job


# ============================================================
# 1. Données synthétiques
# ============================================================

FETCHED_AT = datetime(2026, 11, 28, 10, 30)


def make_payload():
    start = datetime(2026, 11, 28, 7)

    return {
        "latitude": 33.5731,
        "longitude": -7.5898,
        "timezone": "GMT",
        "utc_offset_seconds": 0,
        "hourly_units": dict(job.EXPECTED_UNITS),
        "current_units": {
            **job.EXPECTED_UNITS,
            "interval": "seconds",
        },
        "hourly": {
            "time": [
                (start + timedelta(hours=i)).strftime(
                    "%Y-%m-%dT%H:%M"
                )
                for i in range(9)
            ],
            "temperature_2m": [20.0] * 9,
            "relative_humidity_2m": [65.0] * 9,
            "precipitation": [1.5] * 9,
            "weather_code": [3] * 9,
            "wind_speed_10m": [12.0] * 9,
            "wind_gusts_10m": [25.0] * 9,
        },
        "current": {
            "time": "2026-11-28T10:15",
            "interval": 900,
            "temperature_2m": 21.0,
            "relative_humidity_2m": 70.0,
            "precipitation": 0.5,
            "weather_code": 3,
            "wind_speed_10m": 10.0,
            "wind_gusts_10m": 22.0,
        },
    }


BRONZE_SCHEMA = T.StructType([
    T.StructField("zone_id", T.StringType()),
    T.StructField("data_type", T.StringType()),
    T.StructField("source_model", T.StringType()),
    T.StructField("fetched_at_utc", T.TimestampType()),
    T.StructField("collector", T.StringType()),
    T.StructField("payload_sha256", T.StringType()),
    T.StructField("payload_json", T.StringType()),
    T.StructField("http_status", T.IntegerType()),
    T.StructField("kafka_topic", T.StringType()),
    T.StructField("kafka_partition", T.IntegerType()),
    T.StructField("kafka_offset", T.LongType()),
    T.StructField("bronze_ingested_at_utc", T.TimestampType()),
])


def make_bronze(spark, payload=None, **overrides):
    if payload is None:
        payload = make_payload()

    payload_json = overrides.pop(
        "payload_json",
        json.dumps(payload),
    )

    checksum = hashlib.sha256(
        payload_json.encode("utf-8")
    ).hexdigest()

    record = {
        "zone_id": "CAS",
        "data_type": "forecast",
        "source_model": "best_match",
        "fetched_at_utc": FETCHED_AT,
        "collector": "nifi",
        "payload_sha256": checksum,
        "payload_json": payload_json,
        "http_status": 200,
        "kafka_topic": "meteo-maroc-live",
        "kafka_partition": 0,
        "kafka_offset": 42,
        "bronze_ingested_at_utc": datetime(
            2026, 11, 28, 10, 31
        ),
    }

    record.update(overrides)

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC",
    )

    return spark.createDataFrame(
        [record],
        schema=BRONZE_SCHEMA,
    )


@pytest.fixture
def valid_blocks(spark):
    bronze = make_bronze(spark)

    validated = job.validate_structure(
        job.parse_payloads(bronze)
    )

    valid, _ = job.split_valid_blocks(validated)

    return valid


@pytest.fixture
def observations(valid_blocks):
    return job.flatten_observations(valid_blocks)


# ============================================================
# 2. Parsing et validation structurelle
# ============================================================

def test_parse_valid_payload(spark):
    row = job.parse_payloads(
        make_bronze(spark)
    ).first()

    assert row["parsed_json"]["timezone"] == "GMT"

    assert len(
        row["parsed_json"]["hourly"]["time"]
    ) == 9

    assert row["parsed_json"]["current"]["interval"] == 900


def test_valid_block_is_accepted(spark):
    validated = job.validate_structure(
        job.parse_payloads(make_bronze(spark))
    )

    valid, rejected = job.split_valid_blocks(validated)

    assert valid.count() == 1
    assert rejected.count() == 0


@pytest.mark.parametrize(
    "case, expected_reason",
    [
        ("null_json", "INVALID_JSON"),
        ("metadata", "INVALID_METADATA"),
        ("checksum", "INVALID_CHECKSUM"),
        ("replay", "UNSUPPORTED_DATA_TYPE"),
        ("http_status", "INVALID_HTTP_STATUS"),
        ("timezone", "INVALID_TIMEZONE"),
        ("missing_hourly", "MISSING_HOURLY_BLOCK"),
        ("missing_current", "MISSING_CURRENT_BLOCK"),
        ("array_length", "INCONSISTENT_ARRAY_LENGTH"),
        ("empty_arrays", "INCONSISTENT_ARRAY_LENGTH"),
        ("hourly_units", "INVALID_HOURLY_UNITS"),
        ("current_units", "INVALID_CURRENT_UNITS"),
    ],
)
def test_invalid_blocks(spark, case, expected_reason):
    payload = make_payload()
    overrides = {}

    if case == "null_json":
        overrides["payload_json"] = "null"

    elif case == "metadata":
        overrides["zone_id"] = None

    elif case == "checksum":
        overrides["payload_sha256"] = "0" * 64

    elif case == "replay":
        overrides["data_type"] = "replay"

    elif case == "http_status":
        overrides["http_status"] = 500

    elif case == "timezone":
        payload["timezone"] = "Africa/Casablanca"
        payload["utc_offset_seconds"] = 3600

    elif case == "missing_hourly":
        payload.pop("hourly")

    elif case == "missing_current":
        payload.pop("current")

    elif case == "array_length":
        payload["hourly"]["precipitation"].pop()

    elif case == "empty_arrays":
        for field in payload["hourly"]:
            payload["hourly"][field] = []

    elif case == "hourly_units":
        payload["hourly_units"]["precipitation"] = "cm"

    elif case == "current_units":
        payload["current_units"]["temperature_2m"] = "F"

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
# 3. Transformation hourly et current
# ============================================================

def test_flatten_hourly(valid_blocks):
    rows = job.flatten_hourly(
        valid_blocks
    ).orderBy("valid_time_utc").collect()

    assert len(rows) == 9

    assert all(
        row["observation_type"] == "hourly"
        for row in rows
    )

    assert all(
        row["interval_seconds"] == 3600
        for row in rows
    )

    assert rows[0]["temperature_c"] == 20.0
    assert rows[0]["precipitation_mm"] == 1.5
    assert rows[0]["wind_gusts_kmh"] == 25.0

    assert rows[0]["valid_time_utc"] == datetime(
        2026, 11, 28, 7
    )

    assert rows[-1]["valid_time_utc"] == datetime(
        2026, 11, 28, 15
    )


def test_flatten_current(valid_blocks):
    rows = job.flatten_current(valid_blocks).collect()

    assert len(rows) == 1

    row = rows[0]

    assert row["observation_type"] == "current"
    assert row["interval_seconds"] == 900
    assert row["temperature_c"] == 21.0
    assert row["relative_humidity_pct"] == 70.0

    assert row["valid_time_utc"] == datetime(
        2026, 11, 28, 10, 15
    )


def test_temporal_distribution(observations):
    counts = {
        row["temporal_type"]: row["count"]
        for row in observations.groupBy(
            "temporal_type"
        ).count().collect()
    }

    assert observations.count() == 10

    assert counts == {
        "past_hourly": 4,
        "future_forecast": 5,
        "current": 1,
    }


def test_lead_time_hours(observations):
    future = observations.filter(
        F.col("valid_time_utc")
        == F.lit(datetime(2026, 11, 28, 12))
    ).first()

    past = observations.filter(
        F.col("valid_time_utc")
        == F.lit(datetime(2026, 11, 28, 10))
    ).first()

    current = observations.filter(
        F.col("observation_type") == "current"
    ).first()

    assert future["lead_time_hours"] == pytest.approx(1.5)
    assert past["lead_time_hours"] == pytest.approx(-0.5)
    assert current["lead_time_hours"] == pytest.approx(-0.25)


# ============================================================
# 4. Validation des observations
# ============================================================

def test_valid_observations(observations):
    checked = job.validate_observations(observations)

    valid, rejected = job.split_valid_observations(checked)

    assert valid.count() == 10
    assert rejected.count() == 0

    assert valid.select(
        "quality_status"
    ).distinct().first()[0] == "valid"


@pytest.mark.parametrize(
    "column, value, expected_reason",
    [
        ("zone_id", None, "INVALID_METADATA"),
        ("zone_id", "UNKNOWN", "UNKNOWN_ZONE"),
        ("valid_time_utc", None, "INVALID_TIMESTAMP"),
        (
            "observation_type",
            "invalid",
            "INVALID_OBSERVATION_TYPE",
        ),
        (
            "valid_time_utc",
            datetime(2026, 11, 28, 11, 30),
            "INVALID_HOURLY_ALIGNMENT",
        ),
        ("interval_seconds", 900, "INVALID_INTERVAL"),
        ("temperature_c", None, "MISSING_WEATHER_VALUE"),
        ("temperature_c", float("nan"), "INVALID_NUMERIC_VALUE"),
        ("temperature_c", float("inf"), "INVALID_NUMERIC_VALUE"),
        ("relative_humidity_pct", 120.0, "INVALID_HUMIDITY"),
        ("relative_humidity_pct", -1.0, "INVALID_HUMIDITY"),
        ("precipitation_mm", -1.0, "NEGATIVE_PRECIPITATION"),
        ("wind_speed_kmh", -5.0, "NEGATIVE_WIND_SPEED"),
        ("wind_gusts_kmh", -5.0, "NEGATIVE_WIND_GUSTS"),
    ],
)
def test_invalid_hourly_observations(
    observations,
    column,
    value,
    expected_reason,
):
    hourly = observations.filter(
        F.col("observation_type") == "hourly"
    ).limit(1)

    invalid = hourly.withColumn(
        column,
        F.lit(value).cast(
            hourly.schema[column].dataType
        ),
    )

    checked = job.validate_observations(invalid)

    valid, rejected = job.split_valid_observations(checked)

    assert valid.count() == 0

    rows = rejected.collect()

    assert len(rows) == 1
    assert rows[0]["quality_status"] == "invalid"
    assert rows[0]["rejection_reason"] == expected_reason


def test_current_timestamp_cannot_be_in_future(observations):
    current = observations.filter(
        F.col("observation_type") == "current"
    )

    invalid = current.withColumn(
        "valid_time_utc",
        F.col("fetched_at_utc")
        + F.expr("INTERVAL 15 MINUTES"),
    )

    row = job.validate_observations(invalid).first()

    assert row["quality_status"] == "invalid"

    assert (
        row["rejection_reason"]
        == "INVALID_CURRENT_TIMESTAMP"
    )


def test_current_interval_must_be_positive(observations):
    current = observations.filter(
        F.col("observation_type") == "current"
    )

    invalid = current.withColumn(
        "interval_seconds",
        F.lit(0),
    )

    row = job.validate_observations(invalid).first()

    assert row["quality_status"] == "invalid"
    assert row["rejection_reason"] == "INVALID_INTERVAL"


# ============================================================
# 5. Déduplication et révisions
# ============================================================

def test_exact_duplicates_are_removed(observations):
    checked = job.validate_observations(observations)

    duplicated = checked.unionByName(checked)

    result = job.deduplicate_observations(duplicated)

    assert duplicated.count() == 20
    assert result.count() == 10

    assert result.select(
        *job.FORECAST_BUSINESS_KEY
    ).distinct().count() == 10


def test_forecast_revisions_are_preserved(observations):
    original = observations.filter(
        F.col("temporal_type") == "future_forecast"
    ).orderBy("valid_time_utc").limit(1)

    revision = (
        original
        .withColumn(
            "fetched_at_utc",
            F.col("fetched_at_utc")
            + F.expr("INTERVAL 15 MINUTES"),
        )
        .withColumn(
            "temperature_c",
            F.lit(25.0),
        )
    )

    combined = (
        original
        .unionByName(original)
        .unionByName(revision)
    )

    result = job.deduplicate_observations(combined)

    assert result.count() == 2

    assert result.select(
        "fetched_at_utc"
    ).distinct().count() == 2

    assert result.select(
        "valid_time_utc"
    ).distinct().count() == 1

    temperatures = {
        row["temperature_c"]
        for row in result.collect()
    }

    assert temperatures == {20.0, 25.0}


def test_current_and_hourly_are_distinct(observations):
    hourly = observations.filter(
        F.col("observation_type") == "hourly"
    ).limit(1)

    current = (
        hourly
        .withColumn(
            "observation_type",
            F.lit("current"),
        )
        .withColumn(
            "interval_seconds",
            F.lit(900),
        )
    )

    result = job.deduplicate_observations(
        hourly.unionByName(current)
    )

    assert result.count() == 2

    assert result.select(
        "observation_type"
    ).distinct().count() == 2


def test_highest_kafka_offset_is_preserved(observations):
    original = observations.limit(1)

    newer = (
        original
        .withColumn(
            "kafka_offset",
            F.col("kafka_offset") + 1,
        )
        .withColumn(
            "temperature_c",
            F.lit(30.0),
        )
    )

    rows = job.deduplicate_observations(
        original.unionByName(newer)
    ).collect()

    assert len(rows) == 1
    assert rows[0]["kafka_offset"] == 43
    assert rows[0]["temperature_c"] == 30.0


# ============================================================
# 6. Micro-batch vide
# ============================================================

def test_empty_micro_batch(spark):
    empty = spark.createDataFrame(
        [],
        schema=BRONZE_SCHEMA,
    )

    report = job.process_batch(
        batch_df=empty,
        batch_id=99,
    )

    assert report["batch_id"] == 99
    assert report["bronze_blocks"] == 0
    assert report["publication_status"] == "empty"