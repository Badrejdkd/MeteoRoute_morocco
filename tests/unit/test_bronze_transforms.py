"""Transformations Spark des jobs Bronze, exécutées sur un Spark local (sans Delta/MinIO)."""

import json
from datetime import datetime

import pytest

from tests.conftest import archive_payload

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import Row, types as T  # noqa: E402

from common import storage  # noqa: E402
from processing.batch import meteo_archive_to_bronze as archive_job  # noqa: E402
from processing.batch import osm_roads_to_bronze as osm_job  # noqa: E402
from processing.streaming import meteo_live_to_bronze as stream_job  # noqa: E402


# --------------------------------------------------------------------- archive
def _write_landing(root, run_id, zone, label, payload: bytes, status="success"):
    rel = f"landing/open_meteo_archive/run_id={run_id}/zone_id={zone}/{label}.json"
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    record = {
        "run_id": run_id, "source": "open-meteo", "endpoint": "archive",
        "endpoint_url": "https://archive-api.open-meteo.com/v1/archive",
        "data_type": "historical", "source_model": "best_match", "zone_id": zone,
        "zone_name": zone, "latitude": 33.5, "longitude": -7.6,
        "start_date": label.split("_")[0], "end_date": label.split("_")[1],
        "hourly_variables": "precipitation", "timezone": "GMT", "status": status,
        "request_url": "https://x", "http_status": 200, "fetched_at_utc": "2026-11-27T15:00:00Z",
        "elapsed_ms": 120, "retry_count": 0, "landing_object": rel,
        "landing_uri": f"s3a://bronze/{rel}", "payload_sha256": storage.sha256_bytes(payload),
        "payload_bytes": len(payload), "error": None,
    }
    manifest = root / f"landing/open_meteo_archive/run_id={run_id}/manifest_{zone}_{label}.jsonl"
    manifest.write_text(json.dumps(record) + "\n", encoding="utf-8")
    return rel


def test_archive_landing_files_become_bronze_rows(spark, tmp_path):
    payload = json.dumps(archive_payload()).encode()
    _write_landing(tmp_path, "r1", "CAS", "2024-01-01_2024-12-31", payload)
    _write_landing(tmp_path, "r1", "TNG", "2024-01-01_2024-12-31", payload)
    root = f"file://{tmp_path}/landing/open_meteo_archive"

    manifests = archive_job.read_manifests(spark, root, None)
    payloads = archive_job.read_payloads(spark, root, None)
    bronze = archive_job.build_bronze(manifests, payloads)

    assert bronze.columns == archive_job.BRONZE_COLUMNS
    rows = {r["zone_id"]: r for r in bronze.collect()}
    assert set(rows) == {"CAS", "TNG"}
    cas = rows["CAS"]
    assert cas["sha256_verified"] is True
    assert json.loads(cas["payload_json"])["hourly"]["time"][0] == "2024-01-01T00:00"
    assert cas["fetched_at_utc"] == datetime(2026, 11, 27, 15, 0)
    assert str(cas["start_date"]) == "2024-01-01"


def test_archive_job_reads_a_single_run(spark, tmp_path):
    payload = b'{"hourly": {}}'
    _write_landing(tmp_path, "r1", "CAS", "2024-01-01_2024-12-31", payload)
    _write_landing(tmp_path, "r2", "CAS", "2025-01-01_2025-12-31", payload)
    root = f"file://{tmp_path}/landing/open_meteo_archive"
    bronze = archive_job.build_bronze(archive_job.read_manifests(spark, root, "r2"),
                                      archive_job.read_payloads(spark, root, "r2"))
    assert [r["run_id"] for r in bronze.collect()] == ["r2"]


def test_archive_failed_blocks_and_tampered_files(spark, tmp_path):
    good = b'{"a": 1}'
    rel = _write_landing(tmp_path, "r1", "CAS", "2024-01-01_2024-12-31", good)
    _write_landing(tmp_path, "r1", "TNG", "2024-01-01_2024-12-31", good, status="failed")
    (tmp_path / rel).write_bytes(b'{"a": 2}')                        # fichier modifié après coup
    root = f"file://{tmp_path}/landing/open_meteo_archive"
    rows = archive_job.build_bronze(archive_job.read_manifests(spark, root, None),
                                    archive_job.read_payloads(spark, root, None)).collect()
    assert [r["zone_id"] for r in rows] == ["CAS"]                   # l'échec n'entre pas
    assert rows[0]["sha256_verified"] is False                       # altération détectée


def test_only_new_rows_makes_the_job_idempotent(spark):
    df = spark.createDataFrame([("a",), ("b",)], ["landing_object"])
    existing = spark.createDataFrame([("a",)], ["landing_object"])
    assert [r[0] for r in archive_job.only_new_rows(df, existing).collect()] == ["b"]
    assert archive_job.only_new_rows(df, None).count() == 2


# --------------------------------------------------------------------- streaming Kafka
KAFKA_SCHEMA = T.StructType([
    T.StructField("key", T.BinaryType()),
    T.StructField("value", T.BinaryType()),
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("timestamp", T.TimestampType()),
    T.StructField("timestampType", T.IntegerType()),
    T.StructField("headers", T.ArrayType(T.StructType([
        T.StructField("key", T.StringType()), T.StructField("value", T.BinaryType())]))),
])


def test_kafka_records_are_parsed_with_headers(spark):
    from ingestion.open_meteo.kafka_contract import build_headers

    headers = [Row(key=k, value=v) for k, v in build_headers(
        zone_id="CAS", source="open-meteo", endpoint="forecast", data_type="forecast",
        source_model="best_match", fetched_at_utc="2026-11-27T15:00:05Z", collector="nifi",
        request_url="https://api.open-meteo.com/v1/forecast?x", http_status=200)]
    value = b'{"current": {"precipitation": 1.2}}'
    rows = [
        (b"CAS", value, "meteo-maroc-live", 0, 42, datetime(2026, 11, 27, 15, 0, 6), 0, headers),
        (b"TNG", b"{}", "meteo-maroc-live", 1, 7, datetime(2026, 11, 27, 15, 0, 7), 0, None),
    ]
    out = {r["message_key"]: r for r in
           stream_job.parse_kafka_records(spark.createDataFrame(rows, KAFKA_SCHEMA)).collect()}

    cas = out["CAS"]
    assert cas["zone_id"] == "CAS" and cas["collector"] == "nifi"
    assert cas["http_status"] == 200 and cas["data_type"] == "forecast"
    assert cas["fetched_at_utc"] == datetime(2026, 11, 27, 15, 0, 5)
    assert cas["payload_json"] == value.decode() and cas["payload_bytes"] == len(value)
    assert cas["payload_sha256"] == storage.sha256_bytes(value)
    assert cas["kafka_offset"] == 42 and cas["headers"]["schema_version"] == "1"

    tng = out["TNG"]                                   # message sans en-têtes : repli sur la clé
    assert tng["zone_id"] == "TNG" and tng["data_type"] == "unknown"


def test_streaming_output_matches_contract(spark):
    empty = spark.createDataFrame([], KAFKA_SCHEMA)
    assert stream_job.parse_kafka_records(empty).columns == stream_job.BRONZE_COLUMNS


# --------------------------------------------------------------------- OSM
def test_osm_normalization_from_geopackage_and_shapefile(spark, tmp_path):
    pytest.importorskip("geopandas")
    from tests.unit.test_osm_download import _roads_gdf  # noqa: PLC0415

    from ingestion.osm import download_geofabrik as osm

    gpkg = tmp_path / "r.gpkg"
    _roads_gdf(5).to_file(gpkg, layer="gis_osm_roads_free", driver="GPKG")
    info = osm.extract_roads(gpkg, tmp_path / "w1")
    manifest = {"snapshot_date": "2026-11-26", "sha256": "ab" * 32, "crs": info["crs"],
                "layer_name": info["layer_name"], "format": "gpkg", "file_name": "x.gpkg.zip",
                "source_url": "https://download.geofabrik.de/x", "final_url": None,
                "downloaded_at_utc": "2026-11-27T10:00:00Z", "run_id": "osm_1",
                "license": osm.LICENSE, "attribution": osm.ATTRIBUTION}
    out = osm_job.normalize_roads(spark.read.parquet(str(info["parquet_path"])), manifest)
    assert out.columns == osm_job.BRONZE_COLUMNS
    types = dict(out.dtypes)
    assert types["osm_id"] == "string" and types["code"] == "int"
    assert types["geometry_wkb"] == "binary" and types["snapshot_date"] == "date"
    first = out.orderBy("osm_id").first()
    assert first["osm_id"] == "1000" and first["fclass"] == "motorway"
    assert first["attribution"] == "© OpenStreetMap contributors"

    shp_dir = tmp_path / "shp"
    shp_dir.mkdir()
    gdf = _roads_gdf(3).drop(columns=["maxspeed"])
    gdf["osm_id"] = gdf["osm_id"].astype(str)
    gdf.to_file(shp_dir / "gis_osm_roads_free_1.shp")
    info2 = osm.extract_roads(shp_dir / "gis_osm_roads_free_1.shp", tmp_path / "w2")
    out2 = osm_job.normalize_roads(spark.read.parquet(str(info2["parquet_path"])),
                                   {**manifest, "format": "shp"})
    assert out2.count() == 3 and out2.first()["maxspeed"] is None    # colonne absente -> null


def test_osm_manifest_listing_and_parquet_path(spark, tmp_path):
    prefix = tmp_path / "landing/osm/snapshot_date=2026-11-26/sha256=abcdef123456"
    prefix.mkdir(parents=True)
    manifest = {"sha256": "abcdef123456" + "0" * 52, "snapshot_date": "2026-11-26",
                "parquet_object": "landing/osm/snapshot_date=2026-11-26/sha256=abcdef123456/roads.parquet",
                "columns": ["osm_id", "geometry_wkb"]}
    (prefix / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    root = f"file://{tmp_path}/landing/osm"
    found = osm_job.list_manifests(spark, root)
    assert found[0]["snapshot_date"] == "2026-11-26"
    assert osm_job.parquet_path(root, found[0]) == \
        f"{root}/snapshot_date=2026-11-26/sha256=abcdef123456/roads.parquet"
    assert osm_job.list_manifests(spark, f"file://{tmp_path}/vide") == []


# --------------------------------------------------------------------- jobs complets (Parquet)
def test_archive_job_run_is_idempotent(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("BRONZE_TABLE_FORMAT", "parquet")      # pas de jars Delta en local
    payload = json.dumps(archive_payload()).encode()
    _write_landing(tmp_path, "r1", "CAS", "2024-01-01_2024-12-31", payload)
    root = f"file://{tmp_path}/landing/open_meteo_archive"
    table = f"file://{tmp_path}/meteo_archive_raw"

    assert archive_job.run(spark, root, table, None) == 1
    assert archive_job.run(spark, root, table, None) == 0      # 2e passage : rien de neuf
    _write_landing(tmp_path, "r2", "TNG", "2024-01-01_2024-12-31", payload)
    assert archive_job.run(spark, root, table, None) == 1
    assert spark.read.parquet(table).count() == 2


def test_archive_job_run_without_landing(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("BRONZE_TABLE_FORMAT", "parquet")
    assert archive_job.run(spark, f"file://{tmp_path}/absent", f"file://{tmp_path}/t", None) == 0


def test_osm_job_run_is_idempotent(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("BRONZE_TABLE_FORMAT", "parquet")
    from tests.unit.test_osm_download import _roads_gdf
    from ingestion.osm import download_geofabrik as osm

    gpkg = tmp_path / "r.gpkg"
    _roads_gdf(6).to_file(gpkg, layer="gis_osm_roads_free", driver="GPKG")
    info = osm.extract_roads(gpkg, tmp_path / "work")
    rel = "landing/osm/snapshot_date=2026-11-26/sha256=abcdef123456"
    target = tmp_path / rel
    target.mkdir(parents=True)
    (target / "roads.parquet").write_bytes(info["parquet_path"].read_bytes())
    manifest = {"sha256": "abcdef123456" + "0" * 52, "snapshot_date": "2026-11-26",
                "parquet_object": f"{rel}/roads.parquet", "feature_count": 6,
                "crs": "EPSG:4326", "layer_name": "gis_osm_roads_free", "format": "gpkg",
                "file_name": "morocco-261126-free.gpkg.zip", "source_url": "https://x",
                "downloaded_at_utc": "2026-11-27T10:00:00Z", "run_id": "osm_1",
                "license": osm.LICENSE, "attribution": osm.ATTRIBUTION}
    (target / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    root, table = f"file://{tmp_path}/landing/osm", f"file://{tmp_path}/osm_roads_raw"
    assert osm_job.run(spark, root, table) == 6
    assert osm_job.run(spark, root, table) == 0
    df = spark.read.parquet(table)
    assert df.count() == 6 and df.select("snapshot_date").distinct().count() == 1


def test_bronze_report_covers_the_three_sources(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("BRONZE_TABLE_FORMAT", "parquet")
    from processing.batch import bronze_report

    root = f"file://{tmp_path}"
    payload = json.dumps(archive_payload()).encode()
    _write_landing(tmp_path, "r1", "CAS", "2024-01-01_2024-12-31", payload)
    archive_job.run(spark, f"{root}/landing/open_meteo_archive", f"{root}/meteo_archive_raw", None)

    rows = [(b"CAS", b"{}", "meteo-maroc-live", 0, 1, datetime(2026, 11, 27, 15), 0, None)]
    stream_job.parse_kafka_records(spark.createDataFrame(rows, KAFKA_SCHEMA)) \
        .write.parquet(f"{root}/meteo_forecast_raw")

    result = bronze_report.report(spark, root)
    archive = result["tables"]["meteo_archive_raw"]
    assert archive["rows_api_responses"] == 1 and archive["zones"] == ["CAS"]
    assert archive["sha256_mismatches"] == 0
    assert result["tables"]["meteo_forecast_raw"]["rows_kafka_messages"] == 1
    assert result["tables"]["osm_roads_raw"] is None               # pas encore importé
