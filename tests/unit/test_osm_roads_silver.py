"""Tests unitaires R2 : données routières OSM Bronze vers Silver."""

import hashlib
from datetime import date, datetime, timedelta

import pytest
import shapely

from shapely.geometry import LineString, MultiLineString, Point
from shapely.ops import transform
from pyproj import Geod, Transformer

from pyspark.sql import functions as F
from pyspark.sql import types as T

from processing.batch import osm_roads_to_silver as job


# ============================================================
# 1. Données synthétiques
# ============================================================

GEOD = Geod(ellps="WGS84")

SNAPSHOT_HASH = "a" * 64

DOWNLOADED_AT = datetime(2026, 11, 28, 10, 0)

ROAD_GEOMETRY = LineString([
    (-7.60, 33.57),
    (-7.59, 33.58),
])

ROAD_WKB = shapely.to_wkb(ROAD_GEOMETRY)


BRONZE_SCHEMA = T.StructType([
    T.StructField("osm_id", T.StringType()),
    T.StructField("snapshot_date", T.DateType()),
    T.StructField("snapshot_sha256", T.StringType()),
    T.StructField("code", T.IntegerType()),
    T.StructField("fclass", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("ref", T.StringType()),
    T.StructField("oneway", T.StringType()),
    T.StructField("maxspeed", T.IntegerType()),
    T.StructField("layer", T.IntegerType()),
    T.StructField("bridge", T.StringType()),
    T.StructField("tunnel", T.StringType()),
    T.StructField("geometry_wkb", T.BinaryType()),
    T.StructField("geometry_crs", T.StringType()),
    T.StructField("source_url", T.StringType()),
    T.StructField("source_format", T.StringType()),
    T.StructField("source_file", T.StringType()),
    T.StructField("layer_name", T.StringType()),
    T.StructField("license", T.StringType()),
    T.StructField("attribution", T.StringType()),
    T.StructField("downloaded_at_utc", T.TimestampType()),
    T.StructField("run_id", T.StringType()),
    T.StructField("bronze_ingested_at_utc", T.TimestampType()),
])


def make_record(**overrides):
    record = {
        "osm_id": "123456",
        "snapshot_date": date(2026, 11, 26),
        "snapshot_sha256": SNAPSHOT_HASH,
        "code": 5113,
        "fclass": "primary",
        "name": "Route Test",
        "ref": "N1",
        "oneway": "B",
        "maxspeed": 80,
        "layer": 0,
        "bridge": "F",
        "tunnel": "F",
        "geometry_wkb": ROAD_WKB,
        "geometry_crs": "EPSG:4326",
        "source_url": (
            "https://download.geofabrik.de/"
            "africa/morocco-latest-free.gpkg.zip"
        ),
        "source_format": "gpkg",
        "source_file": "morocco-latest-free.gpkg.zip",
        "layer_name": "gis_osm_roads_free_1",
        "license": "ODbL",
        "attribution": "OpenStreetMap contributors",
        "downloaded_at_utc": DOWNLOADED_AT,
        "run_id": "osm_test_001",
        "bronze_ingested_at_utc": datetime(
            2026, 11, 28, 10, 1
        ),
    }

    record.update(overrides)

    return record


def make_roads(spark, *records):
    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC",
    )

    if not records:
        records = (make_record(),)

    return spark.createDataFrame(
        list(records),
        schema=BRONZE_SCHEMA,
    )


@pytest.fixture
def valid_metadata(spark):
    roads = make_roads(spark)

    classified = job.add_road_class_group(roads)

    checked = job.validate_metadata(classified)

    valid, _ = job.split_valid_metadata(checked)

    return valid


@pytest.fixture
def silver_roads(valid_metadata):
    identified = job.add_road_identifiers(valid_metadata)

    checked = job.validate_geometries(identified)

    valid, _ = job.split_valid_geometries(checked)

    return job.prepare_silver(valid)


# ============================================================
# 2. Filtrage et classification routière
# ============================================================

def test_allowed_road_classes(spark):
    records = [
        make_record(
            osm_id=str(i + 1),
            fclass=road_class,
        )
        for i, road_class in enumerate(
            job.ALLOWED_ROAD_CLASSES
        )
    ]

    roads = make_roads(spark, *records)

    selected, excluded = job.filter_road_classes(roads)

    assert selected.count() == 13
    assert excluded.count() == 0


def test_excluded_road_classes(spark):
    excluded_classes = [
        "track",
        "service",
        "footway",
        "cycleway",
        "pedestrian",
        "steps",
        "path",
        "unknown",
    ]

    records = [
        make_record(
            osm_id=str(i + 1),
            fclass=road_class,
        )
        for i, road_class in enumerate(
            excluded_classes
        )
    ]

    roads = make_roads(spark, *records)

    selected, excluded = job.filter_road_classes(roads)

    assert selected.count() == 0
    assert excluded.count() == len(excluded_classes)


def test_missing_classes_are_kept_for_validation(spark):
    roads = make_roads(
        spark,
        make_record(osm_id="1", fclass=None),
        make_record(osm_id="2", fclass=""),
        make_record(osm_id="3", fclass="   "),
    )

    selected, excluded = job.filter_road_classes(roads)

    assert selected.count() == 3
    assert excluded.count() == 0

    checked = job.validate_metadata(selected)

    valid, rejected = job.split_valid_metadata(checked)

    assert valid.count() == 0
    assert rejected.count() == 3


@pytest.mark.parametrize(
    "road_class, expected_group",
    [
        ("motorway", "motorway"),
        ("motorway_link", "motorway"),
        ("trunk", "trunk"),
        ("trunk_link", "trunk"),
        ("primary", "primary"),
        ("primary_link", "primary"),
        ("secondary", "secondary"),
        ("secondary_link", "secondary"),
        ("tertiary", "tertiary"),
        ("tertiary_link", "tertiary"),
        ("residential", "local"),
        ("unclassified", "local"),
        ("living_street", "local"),
    ],
)
def test_road_class_group(
    spark,
    road_class,
    expected_group,
):
    roads = make_roads(
        spark,
        make_record(fclass=road_class),
    )

    row = job.add_road_class_group(roads).first()

    assert row["road_class_group"] == expected_group


# ============================================================
# 3. Validation des métadonnées
# ============================================================

def test_valid_metadata(spark):
    roads = make_roads(spark)

    checked = job.validate_metadata(roads)

    valid, rejected = job.split_valid_metadata(checked)

    assert valid.count() == 1
    assert rejected.count() == 0


@pytest.mark.parametrize(
    "column, value, expected_reason",
    [
        ("osm_id", None, "MISSING_METADATA"),
        ("snapshot_date", None, "MISSING_METADATA"),
        ("snapshot_sha256", None, "MISSING_METADATA"),
        ("fclass", None, "MISSING_METADATA"),
        ("geometry_wkb", None, "MISSING_METADATA"),
        ("geometry_crs", None, "MISSING_METADATA"),
        ("source_url", None, "MISSING_METADATA"),
        ("license", None, "MISSING_METADATA"),
        ("osm_id", "", "EMPTY_METADATA"),
        ("fclass", "   ", "EMPTY_METADATA"),
        ("geometry_crs", "", "EMPTY_METADATA"),
        ("source_url", "", "EMPTY_METADATA"),
        ("license", "", "EMPTY_METADATA"),
        ("snapshot_sha256", "abc", "INVALID_SNAPSHOT_HASH"),
        ("snapshot_sha256", "z" * 64, "INVALID_SNAPSHOT_HASH"),
        ("osm_id", "abc", "INVALID_OSM_ID"),
        ("osm_id", "0", "INVALID_OSM_ID"),
        ("osm_id", "-123", "INVALID_OSM_ID"),
        ("geometry_wkb", b"", "EMPTY_WKB"),
    ],
)
def test_invalid_metadata(
    spark,
    column,
    value,
    expected_reason,
):
    roads = make_roads(
        spark,
        make_record(**{column: value}),
    )

    checked = job.validate_metadata(roads)

    valid, rejected = job.split_valid_metadata(checked)

    assert valid.count() == 0

    rows = rejected.collect()

    assert len(rows) == 1

    assert (
        rows[0]["rejection_reason"]
        == expected_reason
    )


# ============================================================
# 4. Identifiants déterministes
# ============================================================

def test_geometry_sha256(valid_metadata):
    row = job.add_road_identifiers(
        valid_metadata
    ).first()

    expected_hash = hashlib.sha256(
        ROAD_WKB
    ).hexdigest()

    assert row["geometry_sha256"] == expected_hash


def test_road_segment_id(valid_metadata):
    row = job.add_road_identifiers(
        valid_metadata
    ).first()

    geometry_hash = hashlib.sha256(
        ROAD_WKB
    ).hexdigest()

    expected_id = hashlib.sha256(
        f"123456|{geometry_hash}".encode("utf-8")
    ).hexdigest()

    assert row["road_segment_id"] == expected_id


def test_segment_id_is_stable_across_snapshots(spark):
    roads = make_roads(
        spark,
        make_record(snapshot_sha256="a" * 64),
        make_record(snapshot_sha256="b" * 64),
    )

    identified = job.add_road_identifiers(roads)

    assert identified.select(
        "road_segment_id"
    ).distinct().count() == 1

    assert identified.select(
        *job.BUSINESS_KEY
    ).distinct().count() == 2


def test_geometry_change_creates_new_segment_id(spark):
    new_geometry = LineString([
        (-7.60, 33.57),
        (-7.58, 33.59),
    ])

    roads = make_roads(
        spark,
        make_record(),
        make_record(
            geometry_wkb=shapely.to_wkb(new_geometry)
        ),
    )

    identified = job.add_road_identifiers(roads)

    assert identified.select(
        "geometry_sha256"
    ).distinct().count() == 2

    assert identified.select(
        "road_segment_id"
    ).distinct().count() == 2


def test_different_osm_ids_create_different_segments(spark):
    roads = make_roads(
        spark,
        make_record(osm_id="1"),
        make_record(osm_id="2"),
    )

    identified = job.add_road_identifiers(roads)

    assert identified.select(
        "road_segment_id"
    ).distinct().count() == 2


# ============================================================
# 5. Validation géométrique
# ============================================================

def test_valid_linestring():
    result = job.inspect_geometry(
        ROAD_WKB,
        "EPSG:4326",
    )

    assert result[8] is None
    assert result[1] == "LineString"
    assert result[2] == "EPSG:4326"
    assert result[3] > 0

    geometry = shapely.from_wkb(result[0])

    assert geometry.equals(ROAD_GEOMETRY)


def test_valid_multilinestring():
    geometry = MultiLineString([
        [
            (-7.60, 33.57),
            (-7.59, 33.58),
        ],
        [
            (-7.58, 33.59),
            (-7.57, 33.60),
        ],
    ])

    result = job.inspect_geometry(
        shapely.to_wkb(geometry),
        "EPSG:4326",
    )

    assert result[8] is None
    assert result[1] == "MultiLineString"

    expected_length = GEOD.geometry_length(
        geometry
    )

    assert result[3] == pytest.approx(
        expected_length,
        abs=0.001,
    )


@pytest.mark.parametrize(
    "geometry_wkb, crs, expected_reason",
    [
        (
            None,
            "EPSG:4326",
            "MISSING_GEOMETRY",
        ),
        (
            b"invalid-wkb",
            "EPSG:4326",
            "INVALID_WKB",
        ),
        (
            shapely.to_wkb(LineString()),
            "EPSG:4326",
            "EMPTY_GEOMETRY",
        ),
        (
            shapely.to_wkb(Point(-7.60, 33.57)),
            "EPSG:4326",
            "INVALID_GEOMETRY_TYPE",
        ),
        (
            shapely.to_wkb(
                LineString([
                    (-7.60, 33.57),
                    (-7.60, 33.57),
                ])
            ),
            "EPSG:4326",
            "INVALID_GEOMETRY",
        ),
        (
            ROAD_WKB,
            None,
            "MISSING_CRS",
        ),
        (
            ROAD_WKB,
            "",
            "MISSING_CRS",
        ),
        (
            ROAD_WKB,
            "INVALID_CRS",
            "CRS_TRANSFORMATION_ERROR",
        ),
        (
            shapely.to_wkb(
                LineString([
                    (200.0, 30.0),
                    (201.0, 31.0),
                ])
            ),
            "EPSG:4326",
            "COORDINATES_OUT_OF_RANGE",
        ),
        (
            shapely.to_wkb(
                LineString([
                    (-7.0, 95.0),
                    (-6.0, 96.0),
                ])
            ),
            "EPSG:4326",
            "COORDINATES_OUT_OF_RANGE",
        ),
    ],
)
def test_invalid_geometries(
    geometry_wkb,
    crs,
    expected_reason,
):
    result = job.inspect_geometry(
        geometry_wkb,
        crs,
    )

    assert result[8] == expected_reason

    assert all(
        value is None
        for value in result[:8]
    )


# ============================================================
# 6. CRS et longueurs géodésiques
# ============================================================

def test_crs84_is_normalized():
    result = job.inspect_geometry(
        ROAD_WKB,
        "OGC:CRS84",
    )

    assert result[8] is None
    assert result[2] == "EPSG:4326"

    geometry = shapely.from_wkb(result[0])

    assert geometry.equals(ROAD_GEOMETRY)


def test_reprojection_from_epsg3857():
    transformer = Transformer.from_crs(
        "EPSG:4326",
        "EPSG:3857",
        always_xy=True,
    )

    projected = transform(
        transformer.transform,
        ROAD_GEOMETRY,
    )

    result = job.inspect_geometry(
        shapely.to_wkb(projected),
        "EPSG:3857",
    )

    assert result[8] is None
    assert result[2] == "EPSG:4326"

    normalized = shapely.from_wkb(result[0])

    assert normalized.equals_exact(
        ROAD_GEOMETRY,
        tolerance=1e-8,
    )

    expected_length = GEOD.geometry_length(
        ROAD_GEOMETRY
    )

    assert result[3] == pytest.approx(
        expected_length,
        abs=0.001,
    )


def test_geometry_is_normalized_to_2d():
    geometry = LineString([
        (-7.60, 33.57, 100.0),
        (-7.59, 33.58, 120.0),
    ])

    result = job.inspect_geometry(
        shapely.to_wkb(geometry),
        "EPSG:4326",
    )

    assert result[8] is None

    normalized = shapely.from_wkb(result[0])

    assert not normalized.has_z
    assert normalized.equals(ROAD_GEOMETRY)


def test_geodesic_length():
    result = job.inspect_geometry(
        ROAD_WKB,
        "EPSG:4326",
    )

    _, _, expected_length = GEOD.inv(
        -7.60,
        33.57,
        -7.59,
        33.58,
    )

    assert result[3] == pytest.approx(
        expected_length,
        abs=0.001,
    )


def test_geometry_bounds():
    result = job.inspect_geometry(
        ROAD_WKB,
        "EPSG:4326",
    )

    assert result[4:8] == pytest.approx(
        ROAD_GEOMETRY.bounds
    )


def test_crs_transformer_cache():
    first = job.get_crs_transformer("EPSG:3857")
    second = job.get_crs_transformer("EPSG:3857")

    assert first is second

    assert job.get_crs_transformer(
        "EPSG:4326"
    ) is None


# ============================================================
# 7. Validation géométrique distribuée Spark
# ============================================================

def test_spark_geometry_validation(spark):
    roads = make_roads(
        spark,
        make_record(osm_id="1"),
        make_record(
            osm_id="2",
            geometry_wkb=b"invalid-wkb",
        ),
        make_record(
            osm_id="3",
            geometry_wkb=shapely.to_wkb(
                Point(-7.60, 33.57)
            ),
        ),
    )

    metadata = job.validate_metadata(roads)

    valid_metadata, _ = job.split_valid_metadata(
        metadata
    )

    identified = job.add_road_identifiers(
        valid_metadata
    )

    checked = job.validate_geometries(identified)

    valid, rejected = job.split_valid_geometries(
        checked
    )

    assert valid.count() == 1
    assert rejected.count() == 2

    reasons = {
        row["rejection_reason"]
        for row in rejected.collect()
    }

    assert reasons == {
        "INVALID_WKB",
        "INVALID_GEOMETRY_TYPE",
    }

    assert valid.first()["quality_status"] == "valid"


# ============================================================
# 8. Préparation Silver
# ============================================================

def test_silver_schema(silver_roads):
    assert silver_roads.columns == job.SILVER_COLUMNS

    assert len(silver_roads.columns) == 36

    assert silver_roads.count() == 1


def test_silver_normalized_geometry(silver_roads):
    row = silver_roads.first()

    assert row["geometry_crs"] == "EPSG:4326"
    assert row["source_geometry_crs"] == "EPSG:4326"
    assert row["geometry_type"] == "LineString"
    assert row["quality_status"] == "valid"
    assert row["road_class_group"] == "primary"
    assert row["length_m"] > 0

    geometry = shapely.from_wkb(
        bytes(row["geometry_wkb"])
    )

    assert geometry.equals(ROAD_GEOMETRY)


def test_silver_traceability(silver_roads):
    row = silver_roads.first()

    assert row["osm_id"] == "123456"
    assert row["snapshot_sha256"] == SNAPSHOT_HASH
    assert row["license"] == "ODbL"

    assert row["attribution"] == (
        "OpenStreetMap contributors"
    )

    assert row["silver_job"] == job.JOB_NAME
    assert row["silver_ingested_at_utc"] is not None
    assert row["bronze_ingested_at_utc"] is not None


# ============================================================
# 9. Déduplication
# ============================================================

def test_exact_duplicates_are_removed(spark):
    roads = make_roads(
        spark,
        make_record(),
        make_record(),
    )

    identified = job.add_road_identifiers(roads)

    result = job.deduplicate_roads(identified)

    assert identified.count() == 2
    assert result.count() == 1


def test_latest_download_is_preserved(spark):
    roads = make_roads(
        spark,
        make_record(
            name="Old Road",
            downloaded_at_utc=DOWNLOADED_AT,
        ),
        make_record(
            name="New Road",
            downloaded_at_utc=(
                DOWNLOADED_AT + timedelta(hours=1)
            ),
        ),
    )

    identified = job.add_road_identifiers(roads)

    result = job.deduplicate_roads(identified)

    rows = result.collect()

    assert len(rows) == 1
    assert rows[0]["name"] == "New Road"


def test_latest_bronze_ingestion_is_preserved(spark):
    roads = make_roads(
        spark,
        make_record(
            name="Old Road",
            bronze_ingested_at_utc=datetime(
                2026, 11, 28, 10, 1
            ),
        ),
        make_record(
            name="New Road",
            bronze_ingested_at_utc=datetime(
                2026, 11, 28, 10, 2
            ),
        ),
    )

    identified = job.add_road_identifiers(roads)

    result = job.deduplicate_roads(identified)

    assert result.count() == 1
    assert result.first()["name"] == "New Road"


def test_run_id_breaks_ties(spark):
    roads = make_roads(
        spark,
        make_record(run_id="osm_test_001"),
        make_record(run_id="osm_test_002"),
    )

    identified = job.add_road_identifiers(roads)

    result = job.deduplicate_roads(identified)

    assert result.count() == 1

    assert result.first()["run_id"] == "osm_test_002"


def test_different_snapshots_are_preserved(spark):
    roads = make_roads(
        spark,
        make_record(snapshot_sha256="a" * 64),
        make_record(snapshot_sha256="b" * 64),
    )

    identified = job.add_road_identifiers(roads)

    result = job.deduplicate_roads(identified)

    assert result.count() == 2

    assert result.select(
        *job.BUSINESS_KEY
    ).distinct().count() == 2


# ============================================================
# 10. Statistiques géospatiales
# ============================================================

def test_geometry_statistics(spark):
    roads = spark.createDataFrame(
        [
            (
                1000.0,
                -7.60,
                33.57,
                -7.59,
                33.58,
                "primary",
                "LineString",
                date(2026, 11, 26),
                SNAPSHOT_HASH,
            ),
            (
                2000.0,
                -7.70,
                33.56,
                -7.58,
                33.59,
                "local",
                "LineString",
                date(2026, 11, 26),
                SNAPSHOT_HASH,
            ),
        ],
        [
            "length_m",
            "min_lon",
            "min_lat",
            "max_lon",
            "max_lat",
            "road_class_group",
            "geometry_type",
            "snapshot_date",
            "snapshot_sha256",
        ],
    )

    statistics = job.compute_geometry_statistics(
        roads
    )

    global_stats = statistics["global"]

    assert global_stats["road_count"] == 2
    assert global_stats["min_length_m"] == 1000.0
    assert global_stats["max_length_m"] == 2000.0
    assert global_stats["avg_length_m"] == 1500.0
    assert global_stats["total_length_m"] == 3000.0
    assert global_stats["total_length_km"] == 3.0

    assert global_stats["west"] == -7.70
    assert global_stats["south"] == 33.56
    assert global_stats["east"] == -7.58
    assert global_stats["north"] == 33.59

    classes = {
        row["road_class_group"]: row["road_count"]
        for row in statistics["road_class_distribution"]
    }

    assert classes == {
        "primary": 1,
        "local": 1,
    }

    assert statistics["geometry_type_distribution"] == [
        {
            "geometry_type": "LineString",
            "count": 2,
        }
    ]

    assert len(
        statistics["snapshot_distribution"]
    ) == 1

    assert (
        statistics["snapshot_distribution"][0]["count"]
        == 2
    )