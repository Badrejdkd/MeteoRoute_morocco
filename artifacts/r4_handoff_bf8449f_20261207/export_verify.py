"""Copie en lecture seule et contrôle quatre tables Delta vers ce dossier neuf."""
import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from common import storage
from common.spark_session import get_spark
from machine_learning.inference.build_fact_vigilance import read_complete_run

ROOT = Path('/opt/meteoroute/artifacts/r4_handoff_bf8449f_20261207')
TABLES = {
    'kpi_meteo_period': ('f1d652375c584ee7ad2d0c4c1037cae9', 28290),
    'cube_meteo_monthly': ('9f45f4341e7a41ff922299efcee8c8ac', 2018),
    'fact_vigilance': ('r37d7_20261207_full_01', 131400),
    'fact_vigilance_manifest': ('r37d7_20261207_full_01', 1),
}


def list_objects(client, table):
    return [o for page in client.get_paginator('list_objects_v2').paginate(Bucket='gold', Prefix=table + '/')
            for o in page.get('Contents', [])]


def fingerprint(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def version(spark, path):
    return int(DeltaTable.forPath(spark, path).history(1).select('version').first()[0])


def summarize(df, name, run, count):
    groups = [r.asDict() for r in df.groupBy('run_id').count().collect()]
    if groups != [{'run_id': run, 'count': count}]:
        raise ValueError(f'Contenu ou run inattendu pour {name}: {groups}')
    if name == 'fact_vigilance_manifest':
        marker = df.first()
        if marker.status != 'complete' or marker.row_count != TABLES['fact_vigilance'][1]:
            raise ValueError('Manifeste incomplet ou compte incorrect')
    if name == 'fact_vigilance':
        n = df.select('zone_id').distinct().count()
        if n != 15:
            raise ValueError(f'Nombre de zones inattendu : {n}')
    return groups


def main():
    client = storage.client()
    spark = get_spark('r4_handoff_export')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    inventory = {}
    hashes = {}
    try:
        for name, (run, expected) in TABLES.items():
            source = 's3a://gold/' + name
            v = version(spark, source)
            summarize(spark.read.format('delta').option('versionAsOf', v).load(source), name, run, expected)
            objects = list_objects(client, name)
            if not any('/_delta_log/' in o['Key'] and o['Key'].endswith('.json') for o in objects):
                raise ValueError('Journal Delta absent : ' + name)
            inventory[name] = {'version': v, 'run_id': run, 'rows': expected,
                               'objects': len(objects), 'bytes': sum(o['Size'] for o in objects)}
            print('SOURCE_VERIFIED', name, json.dumps(inventory[name]), flush=True)
        for name in TABLES:
            before = list_objects(client, name)
            for obj in before:
                key = obj['Key']
                if key.endswith('/') and obj['Size'] == 0:
                    continue  # marqueur de répertoire S3, sans contenu Delta
                relative = Path('gold') / Path(key)
                if relative.is_absolute() or '..' in relative.parts:
                    raise ValueError('Clé S3 non sûre')
                dst = ROOT / relative
                dst.parent.mkdir(parents=True, exist_ok=True)
                response = client.get_object(Bucket='gold', Key=key, IfMatch=obj['ETag'])
                digest = hashlib.sha256()
                written = 0
                with dst.open('xb') as f:
                    for chunk in iter(lambda: response['Body'].read(1024 * 1024), b''):
                        written += len(chunk)
                        digest.update(chunk)
                        f.write(chunk)
                if written != obj['Size'] or digest.hexdigest() != fingerprint(dst):
                    raise ValueError('Taille ou SHA-256 incohérent : ' + key)
                hashes[relative.as_posix()] = digest.hexdigest()
            after = list_objects(client, name)
            signature = lambda data: sorted((o['Key'], o['ETag'], o['Size']) for o in data)
            if signature(before) != signature(after) or version(spark, 's3a://gold/' + name) != inventory[name]['version']:
                raise ValueError('Source modifiée pendant la copie : ' + name)
            local = 'file://' + str(ROOT / 'gold' / name)
            if version(spark, local) != inventory[name]['version']:
                raise ValueError('Version Delta exportée incorrecte : ' + name)
            summarize(spark.read.format('delta').load(local), name, *TABLES[name])
            print('EXPORT_VERIFIED', name, 'files=', len([p for p in hashes if p.startswith('gold/' + name + '/')]), flush=True)
        source_facts = read_complete_run(spark, 's3a://gold/fact_vigilance',
            's3a://gold/fact_vigilance_manifest', TABLES['fact_vigilance'][0])
        local_facts = read_complete_run(spark, 'file://' + str(ROOT / 'gold/fact_vigilance'),
            'file://' + str(ROOT / 'gold/fact_vigilance_manifest'), TABLES['fact_vigilance'][0])
        if source_facts.count() != 131400 or local_facts.count() != 131400:
            raise ValueError('Relecture de vigilance incomplète')
        record = {'created_at_utc': datetime.now(timezone.utc).isoformat(), 'source': 'MinIO MeteoRoute gold',
                  'tables': inventory, 'files': len(hashes),
                  'total_bytes': sum((ROOT / p).stat().st_size for p in hashes)}
        with (ROOT / 'export_inventory.json').open('x', encoding='utf-8') as f:
            json.dump(record, f, ensure_ascii=False, indent=2)
            f.write('\n')
        with (ROOT / 'SHA256SUMS').open('x', encoding='utf-8') as f:
            for path, sha in sorted(hashes.items()):
                f.write(f'{sha}  {path}\n')
        print('HANDOFF_VERIFIED=' + json.dumps(record, ensure_ascii=False), flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
