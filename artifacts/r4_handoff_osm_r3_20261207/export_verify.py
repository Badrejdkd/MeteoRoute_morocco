"""Export borné, en lecture seule, des six tables routières Delta vérifiées."""
from pathlib import Path
import hashlib
import json
from datetime import datetime, timezone
from common import storage
from common.spark_session import get_spark
from delta.tables import DeltaTable

ROOT = Path('/opt/meteoroute/artifacts/r4_handoff_osm_r3_20261207')
TABLES = {'silver/osm_roads': 428580, 'silver/zone_buffers': 15,
          'gold/bridge_zone_road': 139230,
          'gold/kpi_vigilance_road/r3road_20261207_01/zone': 5655,
          'gold/kpi_vigilance_road/r3road_20261207_01/period': 377,
          'gold/kpi_vigilance_road/r3road_20261207_01/manifest': 1}


def listing(client, bucket, prefix):
    return [o for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix + '/')
            for o in page.get('Contents', [])]


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for c in iter(lambda: f.read(1024 * 1024), b''): h.update(c)
    return h.hexdigest()


def main():
    client = storage.client()
    spark = get_spark('export_osm_r3_r4')
    hashes, inventory = {}, {}
    try:
        for table, count in TABLES.items():
            bucket, prefix = table.split('/', 1)
            source = 's3a://' + table
            version = DeltaTable.forPath(spark, source).history(1).select('version').first()[0]
            if version != 0 or spark.read.format('delta').option('versionAsOf', version).load(source).count() != count:
                raise ValueError('Version ou effectif source inattendu : ' + table)
            before = listing(client, bucket, prefix)
            if not any('/_delta_log/' in x['Key'] and x['Key'].endswith('.json') for x in before):
                raise ValueError('Journal Delta absent : ' + table)
            for item in before:
                if item['Key'].endswith('/') and item['Size'] == 0: continue
                rel = Path(bucket) / item['Key']
                if '..' in rel.parts: raise ValueError('Chemin non sûr')
                target = ROOT / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                response = client.get_object(Bucket=bucket, Key=item['Key'], IfMatch=item['ETag'])
                h = hashlib.sha256(); size = 0
                with target.open('xb') as f:
                    for chunk in iter(lambda: response['Body'].read(1024 * 1024), b''):
                        f.write(chunk); h.update(chunk); size += len(chunk)
                if size != item['Size'] or digest(target) != h.hexdigest(): raise ValueError('Copie invalide : '+str(rel))
                hashes[rel.as_posix()] = h.hexdigest()
            after = listing(client, bucket, prefix)
            signature = lambda rows: sorted((r['Key'], r['ETag'], r['Size']) for r in rows)
            if signature(before) != signature(after): raise ValueError('Source modifiée : '+table)
            local = 'file://' + str(ROOT / table)
            if DeltaTable.forPath(spark, local).history(1).select('version').first()[0] != version:
                raise ValueError('Version locale invalide : '+table)
            if spark.read.format('delta').load(local).count() != count:
                raise ValueError('Effectif local invalide : '+table)
            inventory[table] = {'version': version, 'rows': count,
                'source_bytes': sum(x['Size'] for x in before)}
            print('TABLE_EXPORT_VERIFIED', table, inventory[table], flush=True)
        manifest = spark.read.format('delta').load('file://' + str(ROOT / 'gold/kpi_vigilance_road/r3road_20261207_01/manifest')).first()
        if manifest.status != 'complete' or manifest.run_id != 'r3road_20261207_01':
            raise ValueError('Manifeste non complet')
        record = {'created_at_utc': datetime.now(timezone.utc).isoformat(), 'tables': inventory,
                  'files': len(hashes), 'total_bytes': sum((ROOT / p).stat().st_size for p in hashes)}
        with (ROOT/'export_inventory.json').open('x', encoding='utf-8') as f: json.dump(record, f, indent=2)
        with (ROOT/'SHA256SUMS').open('x', encoding='utf-8') as f:
            for path, sha in sorted(hashes.items()): f.write(f'{sha}  {path}\n')
        print('ROAD_EXPORT_VERIFIED', json.dumps(record), flush=True)
    finally: spark.stop()


if __name__ == '__main__': main()
