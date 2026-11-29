"""Tests R2 des suites de qualité Great Expectations."""

from datetime import date, datetime

import pytest
import shapely

from shapely.geometry import LineString

from pyspark.sql import functions as F
from pyspark.sql import types as T

from quality import meteo_expectations as meteo
from quality import osm_expectations as osm


# ============================================================
# 1. Données météorologiques synthétiques
# ============================================================

METEO_SCHEMA = T.StructType([
    T.StructField("zone_id", T.StringType(), True),
    T.StructField("valid_time_utc", T.TimestampType(), True),
    T.StructField("fetched_at_utc", T.TimestampType(), True),
    T.StructField("data_type", T.StringType(), True),
    T.StructField("source_model", T.StringType(), True),
    T.StructField("temperature_c", T.DoubleType(), True),
    T.StructField("relative_humidity_pct", T.DoubleType(), True),
    T.StructField("precipitation_mm", T.DoubleType(), True),
    T.StructField("weather_code", T.IntegerType(), True),
    T.StructField("wind_speed_kmh", T.DoubleType(), True),
    T.StructField("wind_gusts_kmh", T.DoubleType(), True),
    T.StructField("quality_status", T.StringType(), True),
])


def make_meteo_record(**overrides):
    record = {
        "zone_id": "CAS",
        "valid_time_utc": datetime(2024, 1, 1, 10),
        "fetched_at_utc": datetime(2026, 11, 28, 10),
        "data_type": "historical",
        "source_model": "best_match",
        "temperature_c": 18.5,
        "relative_humidity_pct": 75.0,
        "precipitation_mm": 2.0,
        "weather_code": 3,
        "wind_speed_kmh": 15.0,
        "wind_gusts_kmh": 25.0,
        "quality_status": "valid",
    }

    record.update(overrides)

    return record


# ============================================================
# 2. Données OSM synthétiques
# ============================================================

OSM_SCHEMA = T.StructType([
    T.StructField("road_segment_id", T.StringType(), True),
    T.StructField("osm_id", T.StringType(), True),
    T.StructField("snapshot_date", T.DateType(), True),
    T.StructField("snapshot_sha256", T.StringType(), True),
    T.StructField("geometry_sha256", T.StringType(), True),
    T.StructField("fclass", T.StringType(), True),
    T.StructField("road_class_group", T.StringType(), True),
    T.StructField("geometry_wkb", T.BinaryType(), True),
    T.StructField("geometry_crs", T.StringType(), True),
    T.StructField("source_geometry_crs", T.StringType(), True),
    T.StructField("geometry_type", T.StringType(), True),
    T.StructField("length_m", T.DoubleType(), True),
    T.StructField("min_lon", T.DoubleType(), True),
    T.StructField("min_lat", T.DoubleType(), True),
    T.StructField("max_lon", T.DoubleType(), True),
    T.StructField("max_lat", T.DoubleType(), True),
    T.StructField("quality_status", T.StringType(), True),
    T.StructField("source_url", T.StringType(), True),
    T.StructField("license", T.StringType(), True),
])


def make_osm_record(**overrides):
    geometry = LineString([
        (-7.60, 33.57),
        (-7.59, 33.58),
    ])

    record = {
        "road_segment_id": "segment_001",
        "osm_id": "123456",
        "snapshot_date": date(2026, 11, 26),
        "snapshot_sha256": "a" * 64,
        "geometry_sha256": "b" * 64,
        "fclass": "primary",
        "road_class_group": "primary",
        "geometry_wkb": shapely.to_wkb(geometry),
        "geometry_crs": "EPSG:4326",
        "source_geometry_crs": "OGC:CRS84",
        "geometry_type": "LineString",
        "length_m": 1450.0,
        "min_lon": -7.60,
        "min_lat": 33.57,
        "max_lon": -7.59,
        "max_lat": 33.58,
        "quality_status": "valid",
        "source_url": (
            "https://download.geofabrik.de/"
            "africa/morocco.html"
        ),
        "license": "ODbL",
    }

    record.update(overrides)

    return record


# ============================================================
# 3. Fixtures : suites Great Expectations
# ============================================================

@pytest.fixture(scope="module")
def meteo_suite():
    return meteo.build_meteo_suite()


@pytest.fixture(scope="module")
def osm_suite():
    return osm.build_osm_suite()


# ============================================================
# 4. Structure de la suite météorologique
# ============================================================

def test_meteo_suite_name(meteo_suite):
    assert meteo_suite.name == "meteo_silver_quality"


def test_meteo_expectation_count(meteo_suite):
    assert len(meteo_suite.expectations) == 29


def test_meteo_required_column_count():
    assert len(meteo.REQUIRED_COLUMNS) == 12


@pytest.mark.parametrize(
    "column",
    METEO_SCHEMA.fieldNames(),
)
def test_meteo_column_exists_rule(meteo_suite, column):
    assert any(
        type(expectation).__name__ == "ExpectColumnToExist"
        and expectation.column == column
        for expectation in meteo_suite.expectations
    )


@pytest.mark.parametrize(
    "column",
    METEO_SCHEMA.fieldNames(),
)
def test_meteo_not_null_rule(meteo_suite, column):
    assert any(
        type(expectation).__name__
        == "ExpectColumnValuesToNotBeNull"
        and expectation.column == column
        for expectation in meteo_suite.expectations
    )


def test_meteo_humidity_rule(meteo_suite):
    rules = [
        expectation
        for expectation in meteo_suite.expectations
        if type(expectation).__name__
        == "ExpectColumnValuesToBeBetween"
        and expectation.column == "relative_humidity_pct"
    ]

    assert len(rules) == 1

    assert rules[0].min_value == 0
    assert rules[0].max_value == 100


@pytest.mark.parametrize(
    "column",
    [
        "precipitation_mm",
        "wind_speed_kmh",
        "wind_gusts_kmh",
    ],
)
def test_meteo_non_negative_rule(meteo_suite, column):
    rules = [
        expectation
        for expectation in meteo_suite.expectations
        if type(expectation).__name__
        == "ExpectColumnValuesToBeBetween"
        and expectation.column == column
    ]

    assert len(rules) == 1
    assert rules[0].min_value == 0


def test_meteo_quality_status_rule(meteo_suite):
    rules = [
        expectation
        for expectation in meteo_suite.expectations
        if type(expectation).__name__
        == "ExpectColumnValuesToBeInSet"
        and expectation.column == "quality_status"
    ]

    assert len(rules) == 1

    assert set(rules[0].value_set) == {"valid"}


# ============================================================
# 5. Structure de la suite OSM
# ============================================================

def test_osm_suite_name(osm_suite):
    assert osm_suite.name == "osm_silver_quality"


def test_osm_expectation_count(osm_suite):
    assert len(osm_suite.expectations) == 50


def test_osm_required_column_count():
    assert len(osm.REQUIRED_COLUMNS) == 19


@pytest.mark.parametrize(
    "column",
    OSM_SCHEMA.fieldNames(),
)
def test_osm_column_exists_rule(osm_suite, column):
    assert any(
        type(expectation).__name__ == "ExpectColumnToExist"
        and expectation.column == column
        for expectation in osm_suite.expectations
    )


@pytest.mark.parametrize(
    "column",
    OSM_SCHEMA.fieldNames(),
)
def test_osm_not_null_rule(osm_suite, column):
    assert any(
        type(expectation).__name__
        == "ExpectColumnValuesToNotBeNull"
        and expectation.column == column
        for expectation in osm_suite.expectations
    )


@pytest.mark.parametrize(
    "column, expected_values",
    [
        (
            "geometry_type",
            {"LineString", "MultiLineString"},
        ),
        (
            "road_class_group",
            {
                "motorway",
                "trunk",
                "primary",
                "secondary",
                "tertiary",
                "local",
            },
        ),
        (
            "geometry_crs",
            {"EPSG:4326"},
        ),
        (
            "quality_status",
            {"valid"},
        ),
    ],
)
def test_osm_allowed_values_rule(
    osm_suite,
    column,
    expected_values,
):
    rules = [
        expectation
        for expectation in osm_suite.expectations
        if type(expectation).__name__
        == "ExpectColumnValuesToBeInSet"
        and expectation.column == column
    ]

    assert len(rules) == 1

    assert set(rules[0].value_set) == expected_values


def test_osm_positive_length_rule(osm_suite):
    rules = [
        expectation
        for expectation in osm_suite.expectations
        if type(expectation).__name__
        == "ExpectColumnValuesToBeBetween"
        and expectation.column == "length_m"
    ]

    assert len(rules) == 1

    assert rules[0].min_value == 0
    assert rules[0].strict_min is True


@pytest.mark.parametrize(
    "column, minimum, maximum",
    [
        ("min_lon", -180, 180),
        ("max_lon", -180, 180),
        ("min_lat", -90, 90),
        ("max_lat", -90, 90),
    ],
)
def test_osm_coordinate_bounds_rule(
    osm_suite,
    column,
    minimum,
    maximum,
):
    rules = [
        expectation
        for expectation in osm_suite.expectations
        if type(expectation).__name__
        == "ExpectColumnValuesToBeBetween"
        and expectation.column == column
    ]

    assert len(rules) == 1

    assert rules[0].min_value == minimum
    assert rules[0].max_value == maximum


@pytest.mark.parametrize(
    "column_a, column_b",
    [
        ("max_lon", "min_lon"),
        ("max_lat", "min_lat"),
    ],
)
def test_osm_bounds_consistency_rule(
    osm_suite,
    column_a,
    column_b,
):
    rules = [
        expectation
        for expectation in osm_suite.expectations
        if type(expectation).__name__
        == "ExpectColumnPairValuesAToBeGreaterThanB"
        and expectation.column_A == column_a
        and expectation.column_B == column_b
    ]

    assert len(rules) == 1

    assert rules[0].or_equal is True


def test_osm_business_key_uniqueness_rule(osm_suite):
    rules = [
        expectation
        for expectation in osm_suite.expectations
        if type(expectation).__name__
        == "ExpectCompoundColumnsToBeUnique"
    ]

    assert len(rules) == 1

    assert list(rules[0].column_list) == [
        "snapshot_sha256",
        "osm_id",
        "geometry_sha256",
    ]


# ============================================================
# 6. Fixtures : exécution réelle des validations météo
# ============================================================

@pytest.fixture(scope="module")
def valid_meteo_result(spark):
    records = [
        make_meteo_record(),
        make_meteo_record(
            zone_id="RBA",
            temperature_c=-5.0,
            relative_humidity_pct=0.0,
            precipitation_mm=0.0,
            wind_speed_kmh=0.0,
            wind_gusts_kmh=0.0,
        ),
        make_meteo_record(
            zone_id="TNG",
            relative_humidity_pct=100.0,
        ),
    ]

    df = spark.createDataFrame(
        records,
        schema=METEO_SCHEMA,
    )

    return meteo.validate_meteo_dataframe(df)


@pytest.fixture(scope="module")
def invalid_meteo_result(spark):
    records = [
        make_meteo_record(),
        make_meteo_record(
            relative_humidity_pct=-1.0,
        ),
        make_meteo_record(
            relative_humidity_pct=101.0,
        ),
        make_meteo_record(
            precipitation_mm=-2.0,
        ),
        make_meteo_record(
            wind_speed_kmh=-5.0,
        ),
        make_meteo_record(
            wind_gusts_kmh=-10.0,
        ),
        make_meteo_record(
            temperature_c=None,
        ),
        make_meteo_record(
            zone_id=None,
        ),
        make_meteo_record(
            quality_status="invalid",
        ),
    ]

    df = spark.createDataFrame(
        records,
        schema=METEO_SCHEMA,
    )

    return meteo.validate_meteo_dataframe(df)


# ============================================================
# 7. Fixtures : exécution réelle des validations OSM
# ============================================================

@pytest.fixture(scope="module")
def valid_osm_result(spark):
    records = [
        make_osm_record(),
        make_osm_record(
            road_segment_id="segment_002",
            osm_id="123457",
            road_class_group="local",
            fclass="residential",
        ),
    ]

    df = spark.createDataFrame(
        records,
        schema=OSM_SCHEMA,
    )

    return osm.validate_osm_dataframe(df)


@pytest.fixture(scope="module")
def invalid_osm_result(spark):
    invalid_cases = [
        {"length_m": 0.0},
        {"length_m": -10.0},
        {"geometry_type": "Point"},
        {"geometry_crs": "EPSG:3857"},
        {"road_class_group": "unknown"},
        {"min_lon": -181.0},
        {"max_lon": 181.0},
        {"min_lat": -91.0},
        {"max_lat": 91.0},
        {"min_lon": -7.50},
        {"min_lat": 33.70},
        {"quality_status": "invalid"},
        {"geometry_wkb": None},
    ]

    records = [make_osm_record()]

    for index, overrides in enumerate(
        invalid_cases,
        start=1,
    ):
        records.append(
            make_osm_record(
                road_segment_id=f"segment_{index + 1}",
                osm_id=str(123456 + index),
                **overrides,
            )
        )

    # Doublon de la clé métier OSM
    records.append(
        make_osm_record(
            road_segment_id="duplicate_segment",
        )
    )

    df = spark.createDataFrame(
        records,
        schema=OSM_SCHEMA,
    )

    return osm.validate_osm_dataframe(df)


# ============================================================
# 8. Lecture des résultats Great Expectations
# ============================================================

def get_failed_columns(result):
    columns = set()

    for item in result["results"]:
        if not item["success"]:
            config = item["expectation_config"]
            kwargs = config.get("kwargs", {})

            if "column" in kwargs:
                columns.add(kwargs["column"])

    return columns


def get_failed_expectation_types(result):
    expectation_types = set()

    for item in result["results"]:
        if not item["success"]:
            config = item["expectation_config"]

            expectation_type = (
                config.get("type")
                or config.get("expectation_type")
            )

            expectation_types.add(expectation_type)

    return expectation_types


# ============================================================
# 9. Validation réelle des données météo
# ============================================================

def test_valid_meteo_success(valid_meteo_result):
    assert valid_meteo_result["success"] is True


def test_valid_meteo_statistics(valid_meteo_result):
    stats = valid_meteo_result["statistics"]

    assert stats["evaluated_expectations"] == 29
    assert stats["successful_expectations"] == 29
    assert stats["unsuccessful_expectations"] == 0
    assert stats["success_percent"] == 100.0


def test_valid_meteo_all_rules_pass(valid_meteo_result):
    assert len(valid_meteo_result["results"]) == 29

    assert all(
        item["success"]
        for item in valid_meteo_result["results"]
    )


def test_invalid_meteo_fails(invalid_meteo_result):
    assert invalid_meteo_result["success"] is False


def test_invalid_meteo_statistics(invalid_meteo_result):
    stats = invalid_meteo_result["statistics"]

    assert stats["evaluated_expectations"] == 29

    assert stats["unsuccessful_expectations"] == 7
    assert stats["successful_expectations"] == 22


@pytest.mark.parametrize(
    "column",
    [
        "relative_humidity_pct",
        "precipitation_mm",
        "wind_speed_kmh",
        "wind_gusts_kmh",
        "temperature_c",
        "zone_id",
        "quality_status",
    ],
)
def test_meteo_invalid_column_detected(
    invalid_meteo_result,
    column,
):
    assert column in get_failed_columns(
        invalid_meteo_result
    )


# ============================================================
# 10. Validation réelle des données OSM
# ============================================================

def test_valid_osm_success(valid_osm_result):
    assert valid_osm_result["success"] is True


def test_valid_osm_statistics(valid_osm_result):
    stats = valid_osm_result["statistics"]

    assert stats["evaluated_expectations"] == 50
    assert stats["successful_expectations"] == 50
    assert stats["unsuccessful_expectations"] == 0
    assert stats["success_percent"] == 100.0


def test_valid_osm_all_rules_pass(valid_osm_result):
    assert len(valid_osm_result["results"]) == 50

    assert all(
        item["success"]
        for item in valid_osm_result["results"]
    )


def test_invalid_osm_fails(invalid_osm_result):
    assert invalid_osm_result["success"] is False


def test_invalid_osm_statistics(invalid_osm_result):
    stats = invalid_osm_result["statistics"]

    assert stats["evaluated_expectations"] == 50

    assert stats["unsuccessful_expectations"] == 13
    assert stats["successful_expectations"] == 37


@pytest.mark.parametrize(
    "column",
    [
        "length_m",
        "geometry_type",
        "geometry_crs",
        "road_class_group",
        "min_lon",
        "max_lon",
        "min_lat",
        "max_lat",
        "quality_status",
        "geometry_wkb",
    ],
)
def test_osm_invalid_column_detected(
    invalid_osm_result,
    column,
):
    assert column in get_failed_columns(
        invalid_osm_result
    )


def test_osm_duplicate_business_key_detected(
    invalid_osm_result,
):
    failed_types = get_failed_expectation_types(
        invalid_osm_result
    )

    assert (
        "expect_compound_columns_to_be_unique"
        in failed_types
    )


def test_osm_inconsistent_bounds_detected(
    invalid_osm_result,
):
    failed_types = get_failed_expectation_types(
        invalid_osm_result
    )

    assert (
        "expect_column_pair_values_a_to_be_greater_than_b"
        in failed_types
    )


# ============================================================
# 11. Isolation et reproductibilité des validations
# ============================================================

def test_meteo_results_are_independent(
    valid_meteo_result,
    invalid_meteo_result,
):
    assert valid_meteo_result["success"] is True
    assert invalid_meteo_result["success"] is False

    assert valid_meteo_result is not invalid_meteo_result


def test_osm_results_are_independent(
    valid_osm_result,
    invalid_osm_result,
):
    assert valid_osm_result["success"] is True
    assert invalid_osm_result["success"] is False

    assert valid_osm_result is not invalid_osm_result


def test_meteo_and_osm_suites_are_independent(
    meteo_suite,
    osm_suite,
):
    assert meteo_suite.name != osm_suite.name

    assert len(meteo_suite.expectations) == 29
    assert len(osm_suite.expectations) == 50