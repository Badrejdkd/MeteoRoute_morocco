"""Tests d'intégration R2 : Delta Lake et quarantaine."""

from datetime import date, datetime, timedelta

import pytest
import shapely

from delta.tables import DeltaTable
from shapely.geometry import LineString, box

from pyspark.sql import functions as F

from common.spark_session import table_exists

from processing.batch import meteo_archive_to_silver as archive
from processing.streaming import meteo_forecast_to_silver as forecast
from processing.batch import osm_roads_to_silver as osm

from spatial import build_zone_buffers as buffers
from spatial import build_bridge_zone_road as bridge

from quality.quarantine import write_quarantine


# ============================================================
# 1. Configuration
# ============================================================

T0 = datetime(2026, 11, 28, 10, 0)
T1 = T0 + timedelta(minutes=30)
VALID_TIME = T0 + timedelta(hours=2)

SNAPSHOT_A = "a" * 64
SNAPSHOT_B = "b" * 64

HASH_A = "c" * 64
HASH_B = "d" * 64


@pytest.fixture(scope="session")
def delta_spark(spark):
    """Vérifier que Spark dispose de Delta Lake."""

    extensions = spark.conf.get(
        "spark.sql.extensions",
        "",
    )

    catalog = spark.conf.get(
        "spark.sql.catalog.spark_catalog",
        "",
    )

    assert "DeltaSparkSessionExtension" in extensions
    assert "DeltaCatalog" in catalog

    spark.conf.set(
        "spark.databricks.delta.snapshotPartitions",
        "2",
    )

    return spark


def read_delta(spark, path):
    return spark.read.format("delta").load(path)


def assert_unique_keys(df, keys):
    assert df.count() == df.select(*keys).distinct().count()


def last_metrics(spark, path):
    return (
        DeltaTable.forPath(spark, path)
        .history(1)
        .select("operationMetrics")
        .first()["operationMetrics"]
    )


def assert_no_merge_changes(spark, path):
    metrics = last_metrics(spark, path)

    for key in [
        "numTargetRowsInserted",
        "numTargetRowsUpdated",
        "numTargetRowsDeleted",
    ]:
        assert int(metrics.get(key, "0")) == 0


# ============================================================
# 2. Données météo historiques
# ============================================================

def make_archive_record(**overrides):
    record = {
        "zone_id": "CAS",
        "valid_time_utc": VALID_TIME,
        "fetched_at_utc": T0,
        "data_type": "historical",
        "source_model": "best_match",
        "temperature_c": 18.0,
        "relative_humidity_pct": 75.0,
        "precipitation_mm": 1.0,
        "weather_code": 3,
        "wind_speed_kmh": 15.0,
        "wind_gusts_kmh": 25.0,
        "quality_status": "valid",
        "landing_object": "archive/test_a.json",
        "payload_sha256": HASH_A,
        "silver_ingested_at_utc": T0,
        "silver_job": archive.JOB_NAME,
    }

    record.update(overrides)

    return record


def archive_df(spark, *records):
    return spark.createDataFrame(
        list(records)
    ).select(*archive.SILVER_COLUMNS)


# ============================================================
# 3. Tests Delta météo historique
# ============================================================

def test_archive_initial_write(delta_spark, tmp_path):
    path = str(tmp_path / "archive")

    df = archive_df(
        delta_spark,
        make_archive_record(),
    )

    assert archive.write_silver(df, path) == 1

    assert table_exists(
        delta_spark,
        path,
        "delta",
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.columns == archive.SILVER_COLUMNS


def test_archive_idempotence(delta_spark, tmp_path):
    path = str(tmp_path / "archive")

    df = archive_df(
        delta_spark,
        make_archive_record(),
    )

    archive.write_silver(df, path)
    archive.write_silver(df, path)

    result = read_delta(delta_spark, path)

    assert result.count() == 1

    assert_unique_keys(
        result,
        archive.BUSINESS_KEY,
    )

    assert_no_merge_changes(delta_spark, path)


def test_archive_new_key_insert(delta_spark, tmp_path):
    path = str(tmp_path / "archive")

    archive.write_silver(
        archive_df(
            delta_spark,
            make_archive_record(),
        ),
        path,
    )

    archive.write_silver(
        archive_df(
            delta_spark,
            make_archive_record(zone_id="RBA"),
        ),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert {
        row["zone_id"]
        for row in result.collect()
    } == {"CAS", "RBA"}


def test_archive_newer_observation_updates(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "archive")

    original = make_archive_record()

    updated = make_archive_record(
        fetched_at_utc=T1,
        temperature_c=22.0,
        payload_sha256=HASH_B,
        silver_ingested_at_utc=T1,
    )

    archive.write_silver(
        archive_df(delta_spark, original),
        path,
    )

    archive.write_silver(
        archive_df(delta_spark, updated),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["temperature_c"] == 22.0
    assert result.first()["fetched_at_utc"] == T1


def test_archive_older_observation_does_not_overwrite(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "archive")

    recent = make_archive_record(
        fetched_at_utc=T1,
        temperature_c=22.0,
    )

    old = make_archive_record(
        fetched_at_utc=T0,
        temperature_c=10.0,
    )

    archive.write_silver(
        archive_df(delta_spark, recent),
        path,
    )

    archive.write_silver(
        archive_df(delta_spark, old),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["temperature_c"] == 22.0

    assert_no_merge_changes(delta_spark, path)


def test_archive_hash_tie_breaker(delta_spark, tmp_path):
    path = str(tmp_path / "archive")

    original = make_archive_record(
        payload_sha256=HASH_A,
    )

    updated = make_archive_record(
        payload_sha256=HASH_B,
        temperature_c=24.0,
    )

    archive.write_silver(
        archive_df(delta_spark, original),
        path,
    )

    archive.write_silver(
        archive_df(delta_spark, updated),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["payload_sha256"] == HASH_B
    assert result.first()["temperature_c"] == 24.0


def test_archive_landing_object_tie_breaker(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "archive")

    original = make_archive_record(
        landing_object="archive/a.json",
    )

    updated = make_archive_record(
        landing_object="archive/z.json",
        temperature_c=26.0,
    )

    archive.write_silver(
        archive_df(delta_spark, original),
        path,
    )

    archive.write_silver(
        archive_df(delta_spark, updated),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1

    assert (
        result.first()["landing_object"]
        == "archive/z.json"
    )


def test_archive_empty_write(delta_spark, tmp_path):
    path = str(tmp_path / "archive")

    df = archive_df(
        delta_spark,
        make_archive_record(),
    ).limit(0)

    assert archive.write_silver(df, path) == 0

    assert not table_exists(
        delta_spark,
        path,
        "delta",
    )


# ============================================================
# 4. Données météo Forecast
# ============================================================

def make_forecast_record(**overrides):
    record = {
        "zone_id": "CAS",
        "valid_time_utc": VALID_TIME,
        "fetched_at_utc": T0,
        "data_type": "forecast",
        "source_model": "best_match",
        "observation_type": "hourly",
        "temporal_type": "future_forecast",
        "interval_seconds": 3600,
        "lead_time_hours": 2.0,
        "temperature_c": 18.0,
        "relative_humidity_pct": 75.0,
        "precipitation_mm": 1.0,
        "weather_code": 3,
        "wind_speed_kmh": 15.0,
        "wind_gusts_kmh": 25.0,
        "quality_status": "valid",
        "collector": "nifi",
        "payload_sha256": HASH_A,
        "kafka_topic": "meteo-maroc-live",
        "kafka_partition": 0,
        "kafka_offset": 10,
        "bronze_ingested_at_utc": T0,
        "silver_ingested_at_utc": T0,
        "silver_job": forecast.JOB_NAME,
    }

    record.update(overrides)

    return record


def forecast_df(spark, *records):
    return spark.createDataFrame(
        list(records)
    ).select(*forecast.SILVER_COLUMNS)


# ============================================================
# 5. Tests Delta Forecast
# ============================================================

def test_forecast_initial_write(delta_spark, tmp_path):
    path = str(tmp_path / "forecast")

    df = forecast_df(
        delta_spark,
        make_forecast_record(),
    )

    assert forecast.write_silver(df, path) == 1

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.columns == forecast.SILVER_COLUMNS


def test_forecast_idempotence(delta_spark, tmp_path):
    path = str(tmp_path / "forecast")

    df = forecast_df(
        delta_spark,
        make_forecast_record(),
    )

    forecast.write_silver(df, path)
    forecast.write_silver(df, path)

    result = read_delta(delta_spark, path)

    assert result.count() == 1

    assert_unique_keys(
        result,
        forecast.FORECAST_BUSINESS_KEY,
    )

    assert_no_merge_changes(delta_spark, path)


def test_forecast_preserves_revisions(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "forecast")

    first_revision = make_forecast_record()

    second_revision = make_forecast_record(
        fetched_at_utc=T1,
        temperature_c=21.0,
        lead_time_hours=1.5,
        kafka_offset=11,
    )

    forecast.write_silver(
        forecast_df(delta_spark, first_revision),
        path,
    )

    forecast.write_silver(
        forecast_df(delta_spark, second_revision),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert_unique_keys(
        result,
        forecast.FORECAST_BUSINESS_KEY,
    )

    assert {
        row["temperature_c"]
        for row in result.collect()
    } == {18.0, 21.0}


def test_forecast_preserves_observation_types(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "forecast")

    hourly = make_forecast_record(
        valid_time_utc=T0,
        observation_type="hourly",
        temporal_type="past_hourly",
        lead_time_hours=0.0,
    )

    current = make_forecast_record(
        valid_time_utc=T0,
        observation_type="current",
        temporal_type="current",
        interval_seconds=900,
        lead_time_hours=0.0,
    )

    forecast.write_silver(
        forecast_df(delta_spark, hourly, current),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert_unique_keys(
        result,
        forecast.FORECAST_BUSINESS_KEY,
    )


def test_forecast_hash_conflict_resolution(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "forecast")

    original = make_forecast_record(
        payload_sha256=HASH_A,
    )

    updated = make_forecast_record(
        payload_sha256=HASH_B,
        temperature_c=23.0,
    )

    forecast.write_silver(
        forecast_df(delta_spark, original),
        path,
    )

    forecast.write_silver(
        forecast_df(delta_spark, updated),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["payload_sha256"] == HASH_B
    assert result.first()["temperature_c"] == 23.0


def test_forecast_offset_conflict_resolution(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "forecast")

    original = make_forecast_record(
        kafka_offset=10,
    )

    updated = make_forecast_record(
        kafka_offset=20,
        temperature_c=24.0,
    )

    forecast.write_silver(
        forecast_df(delta_spark, original),
        path,
    )

    forecast.write_silver(
        forecast_df(delta_spark, updated),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["kafka_offset"] == 20


def test_forecast_lower_priority_does_not_overwrite(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "forecast")

    preferred = make_forecast_record(
        payload_sha256=HASH_B,
        temperature_c=25.0,
    )

    rejected_update = make_forecast_record(
        payload_sha256=HASH_A,
        temperature_c=10.0,
    )

    forecast.write_silver(
        forecast_df(delta_spark, preferred),
        path,
    )

    forecast.write_silver(
        forecast_df(delta_spark, rejected_update),
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["temperature_c"] == 25.0

    assert_no_merge_changes(delta_spark, path)


def test_forecast_empty_write(delta_spark, tmp_path):
    path = str(tmp_path / "forecast")

    df = forecast_df(
        delta_spark,
        make_forecast_record(),
    ).limit(0)

    assert forecast.write_silver(df, path) == 0

    assert not table_exists(
        delta_spark,
        path,
        "delta",
    )


# ============================================================
# 6. Données OSM Silver
# ============================================================

def make_osm_record(**overrides):
    geometry = LineString([
        (-7.60, 33.57),
        (-7.59, 33.58),
    ])

    record = {
        "road_segment_id": "segment_001",
        "osm_id": "123456",
        "snapshot_date": date(2026, 11, 26),
        "snapshot_sha256": SNAPSHOT_A,
        "geometry_sha256": HASH_A,
        "code": 5113,
        "fclass": "primary",
        "road_class_group": "primary",
        "name": "Route Test",
        "ref": "N1",
        "oneway": "B",
        "maxspeed": 80,
        "layer": 0,
        "bridge": "F",
        "tunnel": "F",
        "geometry_wkb": shapely.to_wkb(geometry),
        "geometry_crs": "EPSG:4326",
        "source_geometry_crs": "OGC:CRS84",
        "geometry_type": "LineString",
        "length_m": bridge.compute_geodesic_length(geometry),
        "min_lon": -7.60,
        "min_lat": 33.57,
        "max_lon": -7.59,
        "max_lat": 33.58,
        "quality_status": "valid",
        "source_url": "https://download.geofabrik.de/africa/morocco.html",
        "source_format": "gpkg",
        "source_file": "roads.gpkg",
        "layer_name": "roads",
        "license": "ODbL",
        "attribution": "OpenStreetMap contributors",
        "downloaded_at_utc": T0,
        "run_id": "osm_test_run",
        "bronze_ingested_at_utc": T0,
        "silver_ingested_at_utc": T0,
        "silver_job": osm.JOB_NAME,
    }

    record.update(overrides)

    return record


def osm_df(spark, *records):
    return spark.createDataFrame(
        list(records)
    ).select(*osm.SILVER_COLUMNS)


# ============================================================
# 7. Tests Delta OSM
# ============================================================

def test_osm_initial_write(delta_spark, tmp_path):
    path = str(tmp_path / "osm")

    df = osm_df(
        delta_spark,
        make_osm_record(),
    )

    assert osm.write_silver(
        delta_spark,
        df,
        path,
    ) == 1

    assert read_delta(delta_spark, path).count() == 1


def test_osm_idempotence(delta_spark, tmp_path):
    path = str(tmp_path / "osm")

    df = osm_df(
        delta_spark,
        make_osm_record(),
    )

    osm.write_silver(delta_spark, df, path)
    osm.write_silver(delta_spark, df, path)

    result = read_delta(delta_spark, path)

    assert result.count() == 1

    assert_unique_keys(result, osm.BUSINESS_KEY)


def test_osm_existing_key_is_not_updated(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "osm")

    original = osm_df(
        delta_spark,
        make_osm_record(),
    )

    modified = osm_df(
        delta_spark,
        make_osm_record(
            name="Modified Route",
        ),
    )

    osm.write_silver(delta_spark, original, path)
    osm.write_silver(delta_spark, modified, path)

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["name"] == "Route Test"


def test_osm_preserves_snapshots(delta_spark, tmp_path):
    path = str(tmp_path / "osm")

    first = osm_df(
        delta_spark,
        make_osm_record(),
    )

    second = osm_df(
        delta_spark,
        make_osm_record(
            snapshot_sha256=SNAPSHOT_B,
            snapshot_date=date(2026, 11, 27),
        ),
    )

    osm.write_silver(delta_spark, first, path)
    osm.write_silver(delta_spark, second, path)

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert_unique_keys(result, osm.BUSINESS_KEY)

    assert result.select(
        "snapshot_sha256"
    ).distinct().count() == 2


def test_osm_new_geometry_insert(delta_spark, tmp_path):
    path = str(tmp_path / "osm")

    first = osm_df(
        delta_spark,
        make_osm_record(),
    )

    new_geometry = LineString([
        (-7.60, 33.57),
        (-7.58, 33.59),
    ])

    second = osm_df(
        delta_spark,
        make_osm_record(
            road_segment_id="segment_002",
            geometry_sha256=HASH_B,
            geometry_wkb=shapely.to_wkb(new_geometry),
            length_m=bridge.compute_geodesic_length(
                new_geometry
            ),
            max_lon=-7.58,
            max_lat=33.59,
        ),
    )

    osm.write_silver(delta_spark, first, path)
    osm.write_silver(delta_spark, second, path)

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert_unique_keys(result, osm.BUSINESS_KEY)


def test_osm_empty_write(delta_spark, tmp_path):
    path = str(tmp_path / "osm")

    df = osm_df(
        delta_spark,
        make_osm_record(),
    ).limit(0)

    assert osm.write_silver(
        delta_spark,
        df,
        path,
    ) == 0

    assert not table_exists(
        delta_spark,
        path,
        "delta",
    )


# ============================================================
# 8. Tests Delta Zone Buffers
# ============================================================

def test_buffers_initial_write(delta_spark, tmp_path):
    path = str(tmp_path / "buffers")

    df = buffers.build_buffers_spark_dataframe(
        delta_spark,
        radius_km=10.0,
        pilot_only=True,
    )

    assert buffers.write_silver(
        delta_spark,
        df,
        path,
    ) == 5

    assert read_delta(delta_spark, path).count() == 5


def test_buffers_idempotence(delta_spark, tmp_path):
    path = str(tmp_path / "buffers")

    df = buffers.build_buffers_spark_dataframe(
        delta_spark,
        radius_km=10.0,
        pilot_only=True,
    )

    buffers.write_silver(delta_spark, df, path)
    buffers.write_silver(delta_spark, df, path)

    result = read_delta(delta_spark, path)

    assert result.count() == 5

    assert_unique_keys(
        result,
        buffers.BUFFER_BUSINESS_KEY,
    )

    assert_no_merge_changes(delta_spark, path)


def test_buffers_preserve_different_radii(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "buffers")

    for radius in [5.0, 10.0, 15.0]:

        df = buffers.build_buffers_spark_dataframe(
            delta_spark,
            radius_km=radius,
            pilot_only=True,
        )

        buffers.write_silver(
            delta_spark,
            df,
            path,
        )

    result = read_delta(delta_spark, path)

    assert result.count() == 15

    assert_unique_keys(
        result,
        buffers.BUFFER_BUSINESS_KEY,
    )

    assert {
        row["buffer_radius_km"]
        for row in result.collect()
    } == {5.0, 10.0, 15.0}


def test_buffers_update_changed_metadata(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "buffers")

    original = buffers.build_buffers_spark_dataframe(
        delta_spark,
        radius_km=10.0,
        pilot_only=True,
    )

    buffers.write_silver(
        delta_spark,
        original,
        path,
    )

    modified = original.filter(
        F.col("zone_id") == "CAS"
    ).withColumn(
        "zone_name",
        F.lit("Casablanca_TEST"),
    )

    buffers.write_silver(
        delta_spark,
        modified,
        path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 5

    casablanca = result.filter(
        F.col("zone_id") == "CAS"
    ).first()

    assert casablanca["zone_name"] == "Casablanca_TEST"

    metrics = last_metrics(delta_spark, path)

    assert int(
        metrics.get("numTargetRowsUpdated", "0")
    ) == 1


# ============================================================
# 9. Données Gold Bridge
# ============================================================

def make_bridge_record(
    zone_id="CAS",
    segment_id="segment_001",
    **overrides,
):
    road_geometry = LineString([
        (-7.60, 33.57),
        (-7.59, 33.58),
    ])

    buffer_geometry = box(
        -7.70,
        33.40,
        -7.40,
        33.80,
    )

    road = make_osm_record(
        road_segment_id=segment_id,
    )

    buffer_record = {
        "zone_id": zone_id,
        "zone_name": zone_id,
        "buffer_radius_km": 10.0,
        "pilot": True,
    }

    association = bridge.build_association(
        road=road,
        buffer_record=buffer_record,
        road_geometry=road_geometry,
        buffer_geometry=buffer_geometry,
    )

    assert association is not None

    association.update(overrides)

    return association


def bridge_df(spark, *records):
    return (
        spark.createDataFrame(
            list(records),
            schema=bridge.BRIDGE_SCHEMA,
        )
        .withColumn(
            "gold_ingested_at_utc",
            F.lit(T0),
        )
        .withColumn(
            "gold_job",
            F.lit(bridge.JOB_NAME),
        )
        .select(*bridge.GOLD_COLUMNS)
    )


def make_scope(
    zone_id="CAS",
    snapshot=SNAPSHOT_A,
    radius=10.0,
):
    return {
        "snapshot_sha256": snapshot,
        "buffer_radius_km": radius,
        "zone_id": zone_id,
    }


# ============================================================
# 10. Tests Delta Bridge Zone Road
# ============================================================

def test_bridge_initial_write(delta_spark, tmp_path):
    path = str(tmp_path / "bridge")

    df = bridge_df(
        delta_spark,
        make_bridge_record(),
    )

    assert bridge.write_gold(
        delta_spark,
        df,
        table=path,
    ) == 1

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.columns == bridge.GOLD_COLUMNS


def test_bridge_idempotence(delta_spark, tmp_path):
    path = str(tmp_path / "bridge")

    df = bridge_df(
        delta_spark,
        make_bridge_record(),
    )

    bridge.write_gold(delta_spark, df, table=path)
    bridge.write_gold(delta_spark, df, table=path)

    result = read_delta(delta_spark, path)

    assert result.count() == 1

    assert_unique_keys(
        result,
        bridge.BRIDGE_BUSINESS_KEY,
    )

    assert_no_merge_changes(delta_spark, path)


def test_bridge_update_metadata(delta_spark, tmp_path):
    path = str(tmp_path / "bridge")

    original = bridge_df(
        delta_spark,
        make_bridge_record(),
    )

    updated = bridge_df(
        delta_spark,
        make_bridge_record(
            road_name="Modified Route",
        ),
    )

    bridge.write_gold(
        delta_spark,
        original,
        table=path,
    )

    bridge.write_gold(
        delta_spark,
        updated,
        table=path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["road_name"] == "Modified Route"


def test_bridge_scoped_delete_preserves_other_zones(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "bridge")

    original = bridge_df(
        delta_spark,
        make_bridge_record("CAS", "segment_001"),
        make_bridge_record("CAS", "segment_002"),
        make_bridge_record("RBA", "segment_003"),
    )

    bridge.write_gold(
        delta_spark,
        original,
        table=path,
    )

    updated = bridge_df(
        delta_spark,
        make_bridge_record(
            "CAS",
            "segment_001",
            road_name="Updated CAS",
        ),
    )

    bridge.write_gold(
        delta_spark,
        updated,
        table=path,
        merge_scopes=[make_scope("CAS")],
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    keys = {
        (row["zone_id"], row["road_segment_id"])
        for row in result.collect()
    }

    assert keys == {
        ("CAS", "segment_001"),
        ("RBA", "segment_003"),
    }

    metrics = last_metrics(delta_spark, path)

    assert int(
        metrics.get("numTargetRowsDeleted", "0")
    ) == 1

    assert int(
        metrics.get("numTargetRowsUpdated", "0")
    ) == 1


def test_bridge_scoped_delete_preserves_other_radii(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "bridge")

    original = bridge_df(
        delta_spark,
        make_bridge_record("CAS", "segment_001"),
        make_bridge_record("CAS", "segment_002"),
        make_bridge_record(
            "CAS",
            "segment_002",
            buffer_radius_km=5.0,
        ),
    )

    bridge.write_gold(
        delta_spark,
        original,
        table=path,
    )

    updated = bridge_df(
        delta_spark,
        make_bridge_record("CAS", "segment_001"),
    )

    bridge.write_gold(
        delta_spark,
        updated,
        table=path,
        merge_scopes=[make_scope("CAS", radius=10.0)],
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert result.filter(
        F.col("buffer_radius_km") == 5.0
    ).count() == 1


def test_bridge_preserves_other_snapshots(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "bridge")

    original = bridge_df(
        delta_spark,
        make_bridge_record(),
    )

    new_snapshot = bridge_df(
        delta_spark,
        make_bridge_record(
            snapshot_sha256=SNAPSHOT_B,
            snapshot_date=date(2026, 11, 27),
        ),
    )

    bridge.write_gold(
        delta_spark,
        original,
        table=path,
    )

    bridge.write_gold(
        delta_spark,
        new_snapshot,
        table=path,
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert_unique_keys(
        result,
        bridge.BRIDGE_BUSINESS_KEY,
    )


def test_bridge_invalid_scope_preserves_existing_data(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "bridge")

    original = bridge_df(
        delta_spark,
        make_bridge_record("CAS", "segment_001"),
    )

    bridge.write_gold(
        delta_spark,
        original,
        table=path,
    )

    invalid = bridge_df(
        delta_spark,
        make_bridge_record("RBA", "segment_002"),
    )

    with pytest.raises(
        ValueError,
        match="hors perimetre",
    ):
        bridge.write_gold(
            delta_spark,
            invalid,
            table=path,
            merge_scopes=[make_scope("CAS")],
        )

    result = read_delta(delta_spark, path)

    assert result.count() == 1
    assert result.first()["zone_id"] == "CAS"


# ============================================================
# 11. Données rejetées
# ============================================================

def rejected_df(spark):
    return spark.createDataFrame([
        {
            "zone_id": "CAS",
            "precipitation_mm": -5.0,
            "rejection_reason": "NEGATIVE_PRECIPITATION",
            "silver_ingested_at_utc": T0,
        },
        {
            "zone_id": "RBA",
            "precipitation_mm": -10.0,
            "rejection_reason": "NEGATIVE_PRECIPITATION",
            "silver_ingested_at_utc": T0,
        },
    ])


# ============================================================
# 12. Tests Delta Quarantaine
# ============================================================

def test_quarantine_initial_write(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "quarantine")

    df = rejected_df(delta_spark)

    assert write_quarantine(
        df,
        path,
        "test_job",
    ) == 2

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert "rejection_id" in result.columns
    assert "quarantined_at_utc" in result.columns
    assert "quarantine_job" in result.columns


def test_quarantine_idempotence(delta_spark, tmp_path):
    path = str(tmp_path / "quarantine")

    df = rejected_df(delta_spark)

    write_quarantine(df, path, "test_job")
    write_quarantine(df, path, "test_job")

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert_unique_keys(
        result,
        ["rejection_id"],
    )


def test_quarantine_duplicates_in_same_batch(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "quarantine")

    df = rejected_df(delta_spark)

    duplicated = df.unionByName(df)

    assert write_quarantine(
        duplicated,
        path,
        "test_job",
    ) == 4

    result = read_delta(delta_spark, path)

    assert result.count() == 2


def test_quarantine_ignores_silver_ingestion_timestamp(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "quarantine")

    df = rejected_df(delta_spark)

    write_quarantine(df, path, "test_job")

    modified = df.withColumn(
        "silver_ingested_at_utc",
        F.lit(T1),
    )

    write_quarantine(
        modified,
        path,
        "test_job",
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 2

    assert_unique_keys(
        result,
        ["rejection_id"],
    )


def test_quarantine_new_rejection_insert(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "quarantine")

    df = rejected_df(delta_spark)

    write_quarantine(df, path, "test_job")

    new_rejection = df.filter(
        F.col("zone_id") == "CAS"
    ).withColumn(
        "zone_id",
        F.lit("TNG"),
    )

    write_quarantine(
        new_rejection,
        path,
        "test_job",
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 3

    assert_unique_keys(
        result,
        ["rejection_id"],
    )


def test_quarantine_preserves_rejection_reasons(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "quarantine")

    df = rejected_df(delta_spark)

    write_quarantine(df, path, "test_job")

    new_reason = df.filter(
        F.col("zone_id") == "CAS"
    ).withColumn(
        "rejection_reason",
        F.lit("INVALID_OBSERVATION"),
    )

    write_quarantine(
        new_reason,
        path,
        "test_job",
    )

    result = read_delta(delta_spark, path)

    assert result.count() == 3

    assert result.select(
        "rejection_reason"
    ).distinct().count() == 2


def test_quarantine_traceability(delta_spark, tmp_path):
    path = str(tmp_path / "quarantine")

    write_quarantine(
        rejected_df(delta_spark),
        path,
        "quality_test_job",
    )

    result = read_delta(delta_spark, path)

    for row in result.collect():

        assert len(row["rejection_id"]) == 64

        assert row["quarantined_at_utc"] is not None

        assert (
            row["quarantine_job"]
            == "quality_test_job"
        )


def test_quarantine_column_order_independence(
    delta_spark,
    tmp_path,
):
    path = str(tmp_path / "quarantine")

    df = rejected_df(delta_spark)

    write_quarantine(df, path, "test_job")

    reordered = df.select(
        *reversed(df.columns)
    )

    write_quarantine(
        reordered,
        path,
        "test_job",
    )

    assert read_delta(delta_spark, path).count() == 2


def test_quarantine_empty_write(delta_spark, tmp_path):
    path = str(tmp_path / "quarantine")

    empty = rejected_df(delta_spark).limit(0)

    assert write_quarantine(
        empty,
        path,
        "test_job",
    ) == 0

    assert not table_exists(
        delta_spark,
        path,
        "delta",
    )