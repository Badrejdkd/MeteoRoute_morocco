"""Import du réseau routier OpenStreetMap (extrait Maroc Geofabrik) vers la landing Bronze.

Étape 1/2 de la source S2 (CDC §2.2). L'étape 2 (processing/batch/osm_roads_to_bronze.py,
Spark) écrit la table Delta `bronze/osm_roads_raw`.

Ce que fait le script :
  1. télécharge l'extrait (GeoPackage par défaut, Shapefile en repli) en calculant son SHA-256 ;
  2. déduit la date du snapshot (nom du fichier daté, sinon en-tête Last-Modified) ;
  3. dépose le fichier d'origine tel quel dans MinIO (preuve d'ingestion, rejouable) ;
  4. extrait la couche des routes (tous les tronçons, sans filtrage : c'est le rôle de Silver)
     en Parquet, géométrie en WKB, CRS d'origine conservé (EPSG:4326) ;
  5. écrit un manifeste (URL, version, empreinte, taille, couche, CRS, licence...).

Organisation dans le bucket `bronze` :
    landing/osm/snapshot_date=<AAAA-MM-JJ>/sha256=<12 car.>/<fichier d'origine>.zip
    landing/osm/snapshot_date=<AAAA-MM-JJ>/sha256=<12 car.>/roads.parquet
    landing/osm/snapshot_date=<AAAA-MM-JJ>/sha256=<12 car.>/manifest.json
    landing/osm/_index/<sha256>.json        marqueur : ce fichier exact est déjà importé

Exemples :
    python -m ingestion.osm.download_geofabrik                 # GeoPackage Maroc
    python -m ingestion.osm.download_geofabrik --format shp    # repli Shapefile
    python -m ingestion.osm.download_geofabrik --local-file /tmp/morocco-latest-free.gpkg.zip
"""

from __future__ import annotations

import argparse
import email.utils
import hashlib
import json
import re
import shutil
import sys
import tempfile
import zipfile
from datetime import date, datetime, timezone
from pathlib import Path

import requests

from common import settings, storage
from common.logs import setup_logging

log = setup_logging("osm_download")

FORMATS = {"gpkg": "free.gpkg.zip", "shp": "free.shp.zip"}
LICENSE = "ODbL 1.0 (https://opendatacommons.org/licenses/odbl/)"
ATTRIBUTION = "© OpenStreetMap contributors"
_DATED_NAME = re.compile(r"-(\d{2})(\d{2})(\d{2})-free\.")


def default_url(fmt: str, region: str = settings.GEOFABRIK_REGION) -> str:
    return f"{settings.GEOFABRIK_BASE_URL}/{region}-latest-{FORMATS[fmt]}"


# --------------------------------------------------------------------------- téléchargement
def download(url: str, dest_dir: Path, chunk_size: int = 1024 * 1024) -> dict:
    """Télécharge en flux, calcule SHA-256 et taille. Renvoie les métadonnées HTTP utiles."""
    digest = hashlib.sha256()
    size = 0
    started = datetime.now(timezone.utc)
    with requests.get(url, stream=True, timeout=(15, 300), allow_redirects=True,
                      headers={"User-Agent": settings.user_agent()}) as response:
        response.raise_for_status()
        final_url = response.url
        file_name = Path(final_url.split("?")[0]).name or Path(url).name
        target = dest_dir / file_name
        with target.open("wb") as handle:
            for chunk in response.iter_content(chunk_size=chunk_size):
                handle.write(chunk)
                digest.update(chunk)
                size += len(chunk)
                if size and size % (50 * chunk_size) < chunk_size:
                    log.info("... %d Mo téléchargés", size // (1024 * 1024))
        return {
            "path": target,
            "file_name": file_name,
            "source_url": url,
            "final_url": final_url,
            "sha256": digest.hexdigest(),
            "bytes": size,
            "last_modified": response.headers.get("Last-Modified"),
            "etag": response.headers.get("ETag"),
            "downloaded_at_utc": started.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }


def snapshot_date_from(file_name: str, last_modified: str | None,
                       fallback: date | None = None) -> date:
    """morocco-261126-free.gpkg.zip -> 2026-11-26 ; sinon Last-Modified ; sinon aujourd'hui."""
    match = _DATED_NAME.search(file_name)
    if match:
        yy, mm, dd = (int(g) for g in match.groups())
        return date(2000 + yy, mm, dd)
    if last_modified:
        try:
            return email.utils.parsedate_to_datetime(last_modified).date()
        except (TypeError, ValueError):
            pass
    return fallback or datetime.now(timezone.utc).date()


# --------------------------------------------------------------------------- extraction
def find_roads_dataset(extract_dir: Path) -> tuple[Path, str]:
    """Trouve le GeoPackage ou le Shapefile et le nom de la couche des routes."""
    import pyogrio

    candidates = sorted(extract_dir.rglob("*.gpkg")) + sorted(extract_dir.rglob("*roads*.shp"))
    for path in candidates:
        layers = [str(row[0]) for row in pyogrio.list_layers(path)]
        roads = [name for name in layers if "roads" in name.lower() and "rail" not in name.lower()]
        if roads:
            # Préférence pour la couche "free" de Geofabrik (gis_osm_roads_free[_1])
            roads.sort(key=lambda n: (not n.lower().startswith("gis_osm_roads_free"), n))
            return path, roads[0]
    raise FileNotFoundError(
        f"Aucune couche 'roads' trouvée dans {extract_dir} "
        f"(fichiers vus : {[p.name for p in extract_dir.rglob('*') if p.is_file()][:20]})"
    )


def extract_roads(archive_path: Path, work_dir: Path) -> dict:
    """Dézippe, lit la couche des routes en Arrow et l'écrit en Parquet (géométrie WKB)."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pyogrio

    extract_dir = work_dir / "extract"
    extract_dir.mkdir(parents=True, exist_ok=True)
    if zipfile.is_zipfile(archive_path):
        with zipfile.ZipFile(archive_path) as archive:
            archive.extractall(extract_dir)
    else:
        # Fichier non zippé : un Shapefile vient avec ses fichiers compagnons (.shx, .dbf, .prj...)
        for sibling in archive_path.parent.glob(f"{archive_path.stem}.*"):
            shutil.copy(sibling, extract_dir / sibling.name)

    dataset, layer = find_roads_dataset(extract_dir)
    log.info("lecture de la couche '%s' dans %s", layer, dataset.name)
    meta, table = pyogrio.read_arrow(dataset, layer=layer)

    geometry_name = meta.get("geometry_name") or "wkb_geometry"
    if geometry_name not in table.column_names:
        geometry_name = next((c for c in table.column_names if "geom" in c.lower()), None)
    if geometry_name is None:
        raise ValueError(f"Colonne géométrie introuvable : {table.column_names}")

    columns = {}
    for name in table.column_names:
        column = table[name]
        if name == geometry_name:
            columns["geometry_wkb"] = column.cast(pa.binary())
        else:
            # types de base uniquement (les types SIG exotiques deviennent du texte)
            if pa.types.is_large_string(column.type):
                column = column.cast(pa.string())
            columns[name] = column
    out_table = pa.table(columns)

    parquet_path = work_dir / "roads.parquet"
    pq.write_table(out_table, parquet_path, compression="zstd")
    return {
        "dataset_file": dataset.name,
        "layer_name": layer,
        "crs": meta.get("crs"),
        "geometry_type": meta.get("geometry_type"),
        "feature_count": out_table.num_rows,
        "columns": [c for c in out_table.column_names],
        "parquet_path": parquet_path,
    }


# --------------------------------------------------------------------------- orchestration
def landing_dir(snapshot: date, sha256: str) -> str:
    return f"{settings.LANDING_OSM_PREFIX}/snapshot_date={snapshot.isoformat()}/sha256={sha256[:12]}"


def index_key(sha256: str) -> str:
    return f"{settings.LANDING_OSM_PREFIX}/_index/{sha256}.json"


def run(fmt: str = "gpkg", url: str | None = None, local_file: str | None = None,
        force: bool = False, keep_dir: str | None = None) -> dict:
    storage.check_bucket()
    work_dir = Path(keep_dir) if keep_dir else Path(tempfile.mkdtemp(prefix="osm_"))
    work_dir.mkdir(parents=True, exist_ok=True)
    try:
        if local_file:
            path = Path(local_file)
            info = {"path": path, "file_name": path.name, "source_url": f"file://{path.name}",
                    "final_url": None, "sha256": storage.sha256_file(path),
                    "bytes": path.stat().st_size, "last_modified": None, "etag": None,
                    "downloaded_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
        else:
            url = url or default_url(fmt)
            log.info("téléchargement %s", url)
            info = download(url, work_dir)
        log.info("fichier %s | %.1f Mo | sha256=%s", info["file_name"],
                 info["bytes"] / 1e6, info["sha256"])

        marker = index_key(info["sha256"])
        if not force and storage.exists(marker):
            previous = storage.get_json(marker)
            log.info("snapshot identique déjà importé (%s) : rien à faire (--force pour refaire)",
                     previous.get("landing_dir"))
            return {"status": "skipped", **previous}

        snapshot = snapshot_date_from(info["file_name"], info["last_modified"])
        extracted = extract_roads(info["path"], work_dir)
        prefix = landing_dir(snapshot, info["sha256"])
        run_id = f"osm_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"

        raw_key = f"{prefix}/{info['file_name']}"
        parquet_key = f"{prefix}/roads.parquet"
        storage.upload_file(raw_key, info["path"], "application/zip",
                            metadata={"sha256": info["sha256"]})
        storage.upload_file(parquet_key, extracted["parquet_path"], "application/octet-stream")

        manifest = {
            "run_id": run_id,
            "source": "openstreetmap-geofabrik",
            "region": settings.GEOFABRIK_REGION,
            "format": "gpkg" if extracted["dataset_file"].endswith(".gpkg") else "shp",
            "source_url": info["source_url"],
            "final_url": info["final_url"],
            "file_name": info["file_name"],
            "sha256": info["sha256"],
            "bytes": info["bytes"],
            "last_modified": info["last_modified"],
            "etag": info["etag"],
            "downloaded_at_utc": info["downloaded_at_utc"],
            "snapshot_date": snapshot.isoformat(),
            "dataset_file": extracted["dataset_file"],
            "layer_name": extracted["layer_name"],
            "crs": extracted["crs"],
            "geometry_type": extracted["geometry_type"],
            "feature_count": extracted["feature_count"],
            "columns": extracted["columns"],
            "landing_dir": prefix,
            "raw_object": raw_key,
            "parquet_object": parquet_key,
            "parquet_uri": settings.bronze_uri(parquet_key),
            "license": LICENSE,
            "attribution": ATTRIBUTION,
        }
        storage.put_json(f"{prefix}/manifest.json", manifest)
        storage.put_json(marker, {k: manifest[k] for k in (
            "run_id", "snapshot_date", "sha256", "landing_dir", "feature_count")})
        log.info("OK snapshot %s | couche %s | %d tronçons -> %s", snapshot,
                 extracted["layer_name"], extracted["feature_count"], prefix)
        return {"status": "success", **manifest}
    finally:
        if not keep_dir:
            shutil.rmtree(work_dir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--format", choices=sorted(FORMATS), default="gpkg")
    parser.add_argument("--url", default=None, help="URL complète (remplace --format)")
    parser.add_argument("--local-file", default=None,
                        help="Fichier déjà téléchargé (pas d'appel réseau)")
    parser.add_argument("--force", action="store_true", help="Réimporte même si déjà présent")
    parser.add_argument("--keep-dir", default=None, help="Garder les fichiers de travail ici")
    args = parser.parse_args(argv)
    result = run(args.format, args.url, args.local_file, args.force, args.keep_dir)
    print(json.dumps({k: result.get(k) for k in (
        "status", "snapshot_date", "feature_count", "landing_dir")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
