import zipfile
from datetime import date
from pathlib import Path

import pytest
import responses

from common import settings
from ingestion.osm import download_geofabrik as osm

gpd = pytest.importorskip("geopandas")
shapely = pytest.importorskip("shapely")
from shapely.geometry import LineString  # noqa: E402


def _roads_gdf(n: int = 6):
    classes = ["motorway", "trunk", "primary", "residential", "track", "footway"]
    return gpd.GeoDataFrame(
        {
            "osm_id": [1000 + i for i in range(n)],
            "code": [5111 + i for i in range(n)],
            "fclass": [classes[i % len(classes)] for i in range(n)],
            "name": [f"Route {i}" if i % 2 else None for i in range(n)],
            "ref": ["A1" if i == 0 else None for i in range(n)],
            "oneway": ["B"] * n,
            "maxspeed": [120 if i == 0 else 0 for i in range(n)],
            "layer": [0] * n,
            "bridge": ["F"] * n,
            "tunnel": ["F"] * n,
        },
        geometry=[LineString([(-7.6 + i * 0.01, 33.5), (-7.59 + i * 0.01, 33.51)]) for i in range(n)],
        crs="EPSG:4326",
    )


@pytest.fixture
def gpkg_zip(tmp_path) -> Path:
    gpkg = tmp_path / "morocco-latest-free.gpkg"
    _roads_gdf().to_file(gpkg, layer="gis_osm_roads_free", driver="GPKG")
    rail = gpd.GeoDataFrame({"osm_id": [1]}, geometry=[LineString([(0, 0), (1, 1)])], crs="EPSG:4326")
    rail.to_file(gpkg, layer="gis_osm_railways_free", driver="GPKG")
    archive = tmp_path / "morocco-261126-free.gpkg.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.write(gpkg, gpkg.name)
    return archive


@pytest.fixture
def shp_zip(tmp_path) -> Path:
    shp_dir = tmp_path / "shp"
    shp_dir.mkdir()
    gdf = _roads_gdf(4)
    gdf["osm_id"] = gdf["osm_id"].astype(str)        # VARCHAR dans les Shapefiles Geofabrik
    gdf.to_file(shp_dir / "gis_osm_roads_free_1.shp")
    gdf.head(1).to_file(shp_dir / "gis_osm_railways_free_1.shp")
    archive = tmp_path / "morocco-latest-free.shp.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        for f in shp_dir.iterdir():
            zf.write(f, f.name)
    return archive


def test_snapshot_date_from_dated_file_name():
    assert osm.snapshot_date_from("morocco-261126-free.gpkg.zip", None) == date(2026, 11, 26)


def test_snapshot_date_from_last_modified():
    assert osm.snapshot_date_from("morocco-latest-free.gpkg.zip",
                                  "Wed, 25 Nov 2026 21:14:03 GMT") == date(2026, 11, 25)


def test_default_urls():
    assert osm.default_url("gpkg") == "https://download.geofabrik.de/africa/morocco-latest-free.gpkg.zip"
    assert osm.default_url("shp").endswith("morocco-latest-free.shp.zip")


def test_extract_roads_from_geopackage(gpkg_zip, tmp_path):
    import pyarrow.parquet as pq
    from shapely import wkb

    info = osm.extract_roads(gpkg_zip, tmp_path / "work")
    assert info["layer_name"] == "gis_osm_roads_free"            # pas la couche railways
    assert info["feature_count"] == 6
    assert "4326" in str(info["crs"])
    table = pq.read_table(info["parquet_path"])
    assert {"osm_id", "fclass", "geometry_wkb"} <= set(table.column_names)
    geom = wkb.loads(table.column("geometry_wkb")[0].as_py())
    assert geom.geom_type == "LineString"


def test_extract_roads_from_shapefile(shp_zip, tmp_path):
    info = osm.extract_roads(shp_zip, tmp_path / "work")
    assert info["layer_name"] == "gis_osm_roads_free_1"
    assert info["feature_count"] == 4


def test_run_uploads_raw_file_parquet_manifest_and_is_idempotent(s3, gpkg_zip):
    result = osm.run(local_file=str(gpkg_zip))
    assert result["status"] == "success"
    assert result["snapshot_date"] == "2026-11-26" and result["feature_count"] == 6
    prefix = result["landing_dir"]
    assert prefix.startswith(f"{settings.LANDING_OSM_PREFIX}/snapshot_date=2026-11-26/sha256=")
    assert s3.exists(f"{prefix}/{gpkg_zip.name}") and s3.exists(f"{prefix}/roads.parquet")
    manifest = s3.get_json(f"{prefix}/manifest.json")
    assert manifest["sha256"] == s3.sha256_file(gpkg_zip)
    assert manifest["attribution"] == "© OpenStreetMap contributors"
    assert manifest["parquet_uri"] == f"s3a://bronze/{prefix}/roads.parquet"

    again = osm.run(local_file=str(gpkg_zip))
    assert again["status"] == "skipped"


@responses.activate
def test_download_streams_and_hashes(tmp_path, gpkg_zip):
    data = gpkg_zip.read_bytes()
    responses.add(responses.GET, "https://download.geofabrik.de/africa/morocco-latest-free.gpkg.zip",
                  body=data, status=200, headers={"Last-Modified": "Wed, 25 Nov 2026 21:14:03 GMT"},
                  )
    info = osm.download(osm.default_url("gpkg"), tmp_path)
    assert info["bytes"] == len(data)
    assert info["sha256"] == osm.storage.sha256_bytes(data)
    assert Path(info["path"]).read_bytes() == data
