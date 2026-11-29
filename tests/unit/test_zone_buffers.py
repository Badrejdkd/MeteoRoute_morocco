"""Tests unitaires R2 : construction des buffers météorologiques."""

import math

import geopandas as gpd
import pytest
import shapely

from pyproj import CRS, Geod, Transformer
from shapely.geometry import Point, Polygon

from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.zones import load_zones
from spatial import build_zone_buffers as job


# ============================================================
# 1. Configuration des tests
# ============================================================

LATITUDE = 33.5731
LONGITUDE = -7.5898

GEOD = Geod(ellps="WGS84")

EXPECTED_ZONE_IDS = {
    "TNG", "CAS", "FES", "RAK", "AGA",
    "RBA", "MEK", "OUD", "TET", "AHU",
    "IFR", "BEM", "OZZ", "ERH", "EUN",
}

EXPECTED_PILOT_IDS = {
    "TNG", "CAS", "FES", "RAK", "AGA",
}


@pytest.fixture(scope="module")
def casablanca_buffer():
    return job.build_zone_buffer(
        latitude=LATITUDE,
        longitude=LONGITUDE,
        radius_km=10.0,
    )


@pytest.fixture(scope="module")
def all_buffers():
    return job.build_all_zone_buffers(
        radius_km=10.0,
        pilot_only=False,
    )


@pytest.fixture(scope="module")
def pilot_buffers():
    return job.build_all_zone_buffers(
        radius_km=10.0,
        pilot_only=True,
    )


@pytest.fixture
def buffers_df(spark):
    return job.build_buffers_spark_dataframe(
        spark,
        radius_km=10.0,
        pilot_only=False,
    )


# ============================================================
# 2. Projection locale AEQD
# ============================================================

def test_local_crs_is_projected():
    crs = job.build_local_crs(
        LATITUDE,
        LONGITUDE,
    )

    assert isinstance(crs, CRS)
    assert crs.is_projected


def test_local_crs_uses_meters():
    crs = job.build_local_crs(
        LATITUDE,
        LONGITUDE,
    )

    assert all(
        axis.unit_name == "metre"
        for axis in crs.axis_info
    )


def test_local_crs_uses_aeqd():
    crs = job.build_local_crs(
        LATITUDE,
        LONGITUDE,
    )

    assert "Azimuthal Equidistant" in (
        crs.coordinate_operation.method_name
    )


def test_center_is_projected_to_origin():
    crs = job.build_local_crs(
        LATITUDE,
        LONGITUDE,
    )

    transformer = Transformer.from_crs(
        "EPSG:4326",
        crs,
        always_xy=True,
    )

    x, y = transformer.transform(
        LONGITUDE,
        LATITUDE,
    )

    assert x == pytest.approx(0, abs=0.001)
    assert y == pytest.approx(0, abs=0.001)


@pytest.mark.parametrize(
    "latitude, longitude",
    [
        (91.0, LONGITUDE),
        (-91.0, LONGITUDE),
        (LATITUDE, 181.0),
        (LATITUDE, -181.0),
        (float("nan"), LONGITUDE),
        (float("inf"), LONGITUDE),
        (float("-inf"), LONGITUDE),
        (LATITUDE, float("nan")),
        (LATITUDE, float("inf")),
        (LATITUDE, float("-inf")),
    ],
)
def test_invalid_coordinates(latitude, longitude):
    with pytest.raises(ValueError):
        job.build_local_crs(
            latitude,
            longitude,
        )


# ============================================================
# 3. Construction des buffers
# ============================================================

def test_default_radius():
    assert job.DEFAULT_BUFFER_RADIUS_KM == 10.0


def test_buffer_is_polygon(casablanca_buffer):
    assert isinstance(
        casablanca_buffer,
        Polygon,
    )

    assert casablanca_buffer.geom_type == "Polygon"


def test_buffer_is_valid(casablanca_buffer):
    assert casablanca_buffer.is_valid
    assert not casablanca_buffer.is_empty


def test_buffer_contains_center(casablanca_buffer):
    center = Point(
        LONGITUDE,
        LATITUDE,
    )

    assert casablanca_buffer.covers(center)


def test_buffer_vertex_count(casablanca_buffer):
    expected_vertices = (
        4 * job.BUFFER_QUAD_SEGS
    )

    coordinates = list(
        casablanca_buffer.exterior.coords
    )

    assert len(coordinates) == (
        expected_vertices + 1
    )

    assert coordinates[0] == coordinates[-1]


def test_buffer_bounds(casablanca_buffer):
    min_lon, min_lat, max_lon, max_lat = (
        casablanca_buffer.bounds
    )

    assert min_lon < LONGITUDE < max_lon
    assert min_lat < LATITUDE < max_lat

    assert -180 <= min_lon <= max_lon <= 180
    assert -90 <= min_lat <= max_lat <= 90


def test_default_radius_matches_explicit_radius():
    default_buffer = job.build_zone_buffer(
        LATITUDE,
        LONGITUDE,
    )

    explicit_buffer = job.build_zone_buffer(
        LATITUDE,
        LONGITUDE,
        radius_km=10.0,
    )

    assert default_buffer.equals_exact(
        explicit_buffer,
        tolerance=1e-10,
    )


@pytest.mark.parametrize(
    "radius_km",
    [
        0.0,
        -1.0,
        -10.0,
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_invalid_radius(radius_km):
    with pytest.raises(
        ValueError,
        match="rayon",
    ):
        job.build_zone_buffer(
            LATITUDE,
            LONGITUDE,
            radius_km,
        )


# ============================================================
# 4. Précision géodésique
# ============================================================

@pytest.mark.parametrize(
    "radius_km",
    [5.0, 10.0, 15.0],
)
def test_geodesic_radius_accuracy(radius_km):
    geometry = job.build_zone_buffer(
        LATITUDE,
        LONGITUDE,
        radius_km,
    )

    expected_radius = radius_km * 1000

    for lon, lat in geometry.exterior.coords[:-1]:

        _, _, distance = GEOD.inv(
            LONGITUDE,
            LATITUDE,
            lon,
            lat,
        )

        assert distance == pytest.approx(
            expected_radius,
            abs=job.MAX_RADIUS_ERROR_M,
        )


@pytest.mark.parametrize(
    "radius_km",
    [5.0, 10.0, 15.0],
)
def test_geodesic_area_accuracy(radius_km):
    geometry = job.build_zone_buffer(
        LATITUDE,
        LONGITUDE,
        radius_km,
    )

    stats = job.compute_buffer_statistics(
        LATITUDE,
        LONGITUDE,
        geometry,
        radius_km,
    )

    expected_area = math.pi * radius_km ** 2

    assert stats["theoretical_area_km2"] == (
        pytest.approx(expected_area)
    )

    assert stats["area_km2"] == pytest.approx(
        expected_area,
        rel=0.001,
    )

    assert (
        stats["area_error_pct"]
        <= job.MAX_AREA_ERROR_PCT
    )


@pytest.mark.parametrize(
    "radius_km",
    [5.0, 10.0, 15.0],
)
def test_geodesic_perimeter(radius_km):
    geometry = job.build_zone_buffer(
        LATITUDE,
        LONGITUDE,
        radius_km,
    )

    stats = job.compute_buffer_statistics(
        LATITUDE,
        LONGITUDE,
        geometry,
        radius_km,
    )

    theoretical_perimeter = (
        2 * math.pi * radius_km
    )

    assert stats["perimeter_km"] == pytest.approx(
        theoretical_perimeter,
        rel=0.001,
    )


def test_buffer_statistics(casablanca_buffer):
    stats = job.compute_buffer_statistics(
        LATITUDE,
        LONGITUDE,
        casablanca_buffer,
        radius_km=10.0,
    )

    assert stats["expected_radius_m"] == 10000.0

    assert stats["min_radius_m"] == pytest.approx(
        10000.0,
        abs=1.0,
    )

    assert stats["max_radius_m"] == pytest.approx(
        10000.0,
        abs=1.0,
    )

    assert stats["avg_radius_m"] == pytest.approx(
        10000.0,
        abs=1.0,
    )

    assert (
        stats["max_radius_error_m"]
        <= job.MAX_RADIUS_ERROR_M
    )

    assert (
        stats["area_error_pct"]
        <= job.MAX_AREA_ERROR_PCT
    )

    assert stats["vertex_count"] == 256

    assert stats["area_km2"] > 0
    assert stats["perimeter_km"] > 0


def test_buffer_area_increases_with_radius():
    areas = []

    for radius in [5.0, 10.0, 15.0]:

        geometry = job.build_zone_buffer(
            LATITUDE,
            LONGITUDE,
            radius,
        )

        stats = job.compute_buffer_statistics(
            LATITUDE,
            LONGITUDE,
            geometry,
            radius,
        )

        areas.append(stats["area_km2"])

    assert areas[0] < areas[1] < areas[2]

    assert areas[1] / areas[0] == pytest.approx(
        4.0,
        rel=0.001,
    )

    assert areas[2] / areas[0] == pytest.approx(
        9.0,
        rel=0.001,
    )


# ============================================================
# 5. Couverture des zones météorologiques
# ============================================================

def test_all_zones_are_generated(all_buffers):
    assert len(all_buffers) == 15

    actual_ids = {
        buffer["zone_id"]
        for buffer in all_buffers
    }

    assert actual_ids == EXPECTED_ZONE_IDS


def test_zone_ids_are_unique(all_buffers):
    zone_ids = [
        buffer["zone_id"]
        for buffer in all_buffers
    ]

    assert len(zone_ids) == len(set(zone_ids))


def test_pilot_zones_only(pilot_buffers):
    assert len(pilot_buffers) == 5

    actual_ids = {
        buffer["zone_id"]
        for buffer in pilot_buffers
    }

    assert actual_ids == EXPECTED_PILOT_IDS

    assert all(
        buffer["pilot"]
        for buffer in pilot_buffers
    )


def test_pilot_distribution(all_buffers):
    pilots = [
        buffer
        for buffer in all_buffers
        if buffer["pilot"]
    ]

    non_pilots = [
        buffer
        for buffer in all_buffers
        if not buffer["pilot"]
    ]

    assert len(pilots) == 5
    assert len(non_pilots) == 10


def test_all_geometries_are_valid(all_buffers):
    for buffer in all_buffers:

        geometry = buffer["geometry"]

        assert geometry.is_valid
        assert not geometry.is_empty
        assert geometry.geom_type == "Polygon"

        assert buffer["quality_status"] == "valid"
        assert buffer["geometry_crs"] == "EPSG:4326"


def test_all_buffers_contain_their_center(all_buffers):
    for buffer in all_buffers:

        center = Point(
            buffer["longitude"],
            buffer["latitude"],
        )

        assert buffer["geometry"].covers(center)


def test_all_buffers_respect_quality_thresholds(
    all_buffers,
):
    for buffer in all_buffers:

        assert (
            buffer["max_radius_error_m"]
            <= job.MAX_RADIUS_ERROR_M
        )

        assert (
            buffer["area_error_pct"]
            <= job.MAX_AREA_ERROR_PCT
        )

        assert buffer["buffer_radius_km"] == 10.0
        assert buffer["vertex_count"] == 256


def test_zone_metadata_is_preserved(all_buffers):
    zones = {
        zone.zone_id: zone
        for zone in load_zones()
    }

    for buffer in all_buffers:

        zone = zones[buffer["zone_id"]]

        assert buffer["zone_name"] == zone.zone_name

        assert buffer["latitude"] == zone.latitude
        assert buffer["longitude"] == zone.longitude

        assert buffer["region"] == zone.region

        assert (
            buffer["climate_group"]
            == zone.climate_group
        )

        assert buffer["pilot"] == zone.pilot


@pytest.mark.parametrize(
    "radius_km",
    [5.0, 10.0, 15.0],
)
def test_configurable_radius_for_all_zones(radius_km):
    buffers = job.build_all_zone_buffers(
        radius_km=radius_km,
    )

    assert len(buffers) == 15

    for buffer in buffers:

        assert buffer["buffer_radius_km"] == radius_km

        assert buffer["expected_radius_m"] == (
            radius_km * 1000
        )

        assert buffer["quality_status"] == "valid"


# ============================================================
# 6. Contrôles des seuils de qualité
# ============================================================

@pytest.mark.parametrize(
    "field, invalid_value, expected_message",
    [
        (
            "max_radius_error_m",
            2.0,
            "Erreur de rayon",
        ),
        (
            "area_error_pct",
            0.2,
            "Erreur de superficie",
        ),
    ],
)
def test_quality_threshold_rejection(
    monkeypatch,
    field,
    invalid_value,
    expected_message,
):
    original = job.compute_buffer_statistics

    def invalid_statistics(*args, **kwargs):

        stats = original(*args, **kwargs)

        stats[field] = invalid_value

        return stats

    monkeypatch.setattr(
        job,
        "compute_buffer_statistics",
        invalid_statistics,
    )

    with pytest.raises(
        ValueError,
        match=expected_message,
    ):
        job.build_all_zone_buffers(
            radius_km=10.0,
        )


# ============================================================
# 7. GeoDataFrame
# ============================================================

def test_geodataframe_type_and_crs():
    gdf = job.build_zones_geodataframe()

    assert isinstance(
        gdf,
        gpd.GeoDataFrame,
    )

    assert gdf.crs == CRS.from_epsg(4326)

    assert len(gdf) == 15


def test_geodataframe_geometry_quality():
    gdf = job.build_zones_geodataframe()

    assert not gdf.geometry.isna().any()

    assert not gdf.geometry.is_empty.any()

    assert gdf.geometry.is_valid.all()

    assert (
        gdf.geometry.geom_type == "Polygon"
    ).all()

    assert not gdf["zone_id"].duplicated().any()


def test_pilot_geodataframe():
    gdf = job.build_zones_geodataframe(
        pilot_only=True,
    )

    assert len(gdf) == 5

    assert set(gdf["zone_id"]) == EXPECTED_PILOT_IDS

    assert gdf["pilot"].all()


def test_duplicate_zones_are_rejected(
    monkeypatch,
    all_buffers,
):
    duplicated_buffers = [
        dict(all_buffers[0]),
        dict(all_buffers[0]),
    ]

    monkeypatch.setattr(
        job,
        "build_all_zone_buffers",
        lambda **kwargs: duplicated_buffers,
    )

    with pytest.raises(
        ValueError,
        match="dupliquées",
    ):
        job.build_zones_geodataframe()


# ============================================================
# 8. Sérialisation WKB
# ============================================================

def test_wkb_roundtrip(casablanca_buffer):
    wkb = shapely.to_wkb(
        casablanca_buffer
    )

    restored = shapely.from_wkb(wkb)

    assert isinstance(wkb, bytes)

    assert restored.equals_exact(
        casablanca_buffer,
        tolerance=0.0,
    )

    assert restored.is_valid


def test_all_buffers_wkb_roundtrip(all_buffers):
    for buffer in all_buffers:

        original = buffer["geometry"]

        wkb = shapely.to_wkb(original)

        restored = shapely.from_wkb(wkb)

        assert restored.equals_exact(
            original,
            tolerance=0.0,
        )


# ============================================================
# 9. DataFrame Spark et schéma Silver
# ============================================================

def test_spark_dataframe_schema(buffers_df):
    expected_columns = [
        field.name
        for field in job.BUFFER_SCHEMA.fields
    ] + [
        "silver_ingested_at_utc",
        "silver_job",
    ]

    assert buffers_df.columns == expected_columns

    assert len(buffers_df.columns) == 29

    assert isinstance(
        buffers_df.schema["geometry_wkb"].dataType,
        T.BinaryType,
    )

    assert isinstance(
        buffers_df.schema["buffer_radius_km"].dataType,
        T.DoubleType,
    )

    assert isinstance(
        buffers_df.schema["pilot"].dataType,
        T.BooleanType,
    )

    assert isinstance(
        buffers_df.schema["vertex_count"].dataType,
        T.IntegerType,
    )


def test_spark_dataframe_zone_count(buffers_df):
    assert buffers_df.count() == 15

    assert buffers_df.select(
        "zone_id"
    ).distinct().count() == 15


def test_spark_dataframe_business_key(buffers_df):
    assert job.BUFFER_BUSINESS_KEY == [
        "zone_id",
        "buffer_radius_km",
    ]

    duplicates = (
        buffers_df
        .groupBy(*job.BUFFER_BUSINESS_KEY)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    assert duplicates == 0


def test_spark_dataframe_no_null_values(buffers_df):
    rows = buffers_df.collect()

    for row in rows:

        assert all(
            value is not None
            for value in row
        )


def test_spark_dataframe_quality(buffers_df):
    invalid = buffers_df.filter(
        ~F.col("quality_status").eqNullSafe("valid")
    ).count()

    assert invalid == 0

    assert buffers_df.filter(
        F.col("geometry_crs") != "EPSG:4326"
    ).count() == 0

    assert buffers_df.filter(
        F.col("geometry_type") != "Polygon"
    ).count() == 0


def test_spark_dataframe_traceability(buffers_df):
    for row in buffers_df.collect():

        assert row["buffer_method"] == "aeqd_geodesic"

        assert row["silver_job"] == job.JOB_NAME

        assert row["silver_ingested_at_utc"] is not None


def test_spark_dataframe_wkb_geometry(buffers_df):
    for row in buffers_df.collect():

        geometry = shapely.from_wkb(
            bytes(row["geometry_wkb"])
        )

        center = Point(
            row["longitude"],
            row["latitude"],
        )

        assert geometry.is_valid
        assert geometry.geom_type == "Polygon"
        assert geometry.covers(center)

        assert geometry.bounds == pytest.approx(
            (
                row["min_lon"],
                row["min_lat"],
                row["max_lon"],
                row["max_lat"],
            )
        )


def test_spark_dataframe_pilot_only(spark):
    df = job.build_buffers_spark_dataframe(
        spark,
        radius_km=10.0,
        pilot_only=True,
    )

    assert df.count() == 5

    actual_ids = {
        row["zone_id"]
        for row in df.select("zone_id").collect()
    }

    assert actual_ids == EXPECTED_PILOT_IDS


def test_different_radii_have_distinct_keys(spark):
    buffers_5 = job.build_buffers_spark_dataframe(
        spark,
        radius_km=5.0,
    )

    buffers_10 = job.build_buffers_spark_dataframe(
        spark,
        radius_km=10.0,
    )

    buffers_15 = job.build_buffers_spark_dataframe(
        spark,
        radius_km=15.0,
    )

    combined = (
        buffers_5
        .unionByName(buffers_10)
        .unionByName(buffers_15)
    )

    assert combined.count() == 45

    assert combined.select(
        *job.BUFFER_BUSINESS_KEY
    ).distinct().count() == 45


# ============================================================
# 10. Protection avant publication Delta
# ============================================================

def test_empty_publication_is_rejected(
    spark,
    buffers_df,
):
    empty_df = buffers_df.limit(0)

    with pytest.raises(
        ValueError,
        match="Aucun buffer",
    ):
        job.write_silver(
            spark,
            empty_df,
            table="unused_test_path",
        )


def test_duplicate_publication_is_rejected(
    spark,
    buffers_df,
):
    duplicated = buffers_df.unionByName(
        buffers_df
    )

    with pytest.raises(
        ValueError,
        match="dupliquees",
    ):
        job.write_silver(
            spark,
            duplicated,
            table="unused_test_path",
        )