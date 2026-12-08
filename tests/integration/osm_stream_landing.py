"""Adaptation R3 bornée en mémoire de l'extraction R1, sans modifier R1/R2.

Réutilise l'orchestration et le contrat de manifeste R1. Le téléchargement
préalable est conservé sur disque, sa provenance HTTP effective est explicite.
"""
from datetime import datetime, timezone
from pathlib import Path
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pyogrio
from common import storage
from ingestion.osm import download_geofabrik as job

ROOT = Path('/opt/meteoroute/artifacts/osm_r3_20261207')
ARCHIVE = ROOT / 'morocco-261130-free.gpkg.zip'
SOURCE = 'https://download.geofabrik.de/africa/morocco-261130-free.gpkg.zip'
FINAL = 'http://download.geofabrik.de/africa/morocco/morocco-261130-free.gpkg.zip'
SHA = '777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518'


def reuse_download(url, work_dir):
    if url != SOURCE or ARCHIVE.stat().st_size != 508587887 or storage.sha256_file(ARCHIVE) != SHA:
        raise ValueError('Archive téléchargée incohérente')
    return {'path': ARCHIVE, 'file_name': ARCHIVE.name, 'source_url': SOURCE, 'final_url': FINAL,
            'sha256': SHA, 'bytes': ARCHIVE.stat().st_size,
            'last_modified': 'Tue, 01 Dec 2026 03:04:34 GMT', 'etag': None,
            'downloaded_at_utc': '2026-12-07T20:47:45Z'}


def extract_streaming(archive_path, work_dir):
    extraction = work_dir / 'extract'
    extraction.mkdir(parents=True, exist_ok=False)
    with zipfile.ZipFile(archive_path) as archive:
        for item in archive.infolist():
            if not (extraction / item.filename).resolve().is_relative_to(extraction.resolve()):
                raise ValueError('Chemin ZIP non sûr')
        archive.extractall(extraction)
    dataset, layer = job.find_roads_dataset(extraction)
    output = work_dir / 'roads.parquet'
    if output.exists():
        raise FileExistsError(output)
    count = 0
    writer = None
    with pyogrio.open_arrow(dataset, layer=layer, batch_size=8192, use_pyarrow=True) as (meta, reader):
        try:
            geom = meta.get('geometry_name') or 'wkb_geometry'
            columns = None
            for batch in reader:
                if geom not in batch.schema.names:
                    geom = next((c for c in batch.schema.names if 'geom' in c.lower()), None)
                if geom is None:
                    raise ValueError('Géométrie introuvable')
                arrays, names = [], []
                for name, column in zip(batch.schema.names, batch.columns):
                    if name == geom:
                        name, column = 'geometry_wkb', column.cast(pa.binary())
                    elif pa.types.is_large_string(column.type):
                        column = column.cast(pa.string())
                    names.append(name)
                    arrays.append(column)
                table = pa.Table.from_arrays(arrays, names=names)
                if writer is None:
                    columns = names
                    writer = pq.ParquetWriter(output, table.schema, compression='zstd')
                writer.write_table(table)
                count += table.num_rows
            if writer is None:
                raise ValueError('Couche routière vide')
        finally:
            if writer is not None:
                writer.close()
    return {'dataset_file': dataset.name, 'layer_name': layer, 'crs': meta.get('crs'),
            'geometry_type': meta.get('geometry_type'), 'feature_count': count,
            'columns': columns, 'parquet_path': output}


if __name__ == '__main__':
    work = ROOT / 'stream_landing_work'
    work.mkdir(exist_ok=False)
    job.download = reuse_download
    job.extract_roads = extract_streaming
    result = job.run(fmt='gpkg', url=SOURCE, keep_dir=str(work))
    print('OSM_LANDING_RESULT', result['status'], result.get('snapshot_date'), result.get('feature_count'), flush=True)
