"""Read-only Spark verification of the published R1 historical Bronze table."""
import json
from collections import Counter
from pathlib import Path

from pyspark.sql import functions as F, types as T
from common.spark_session import get_spark

RUN = 'r37c_archive_20261207_01'
TABLE = 's3a://bronze/meteo_archive_raw'


def main():
    expected = {}
    for year in range(2021, 2026):
        report = Path(f'tests/integration/r37c_archive_20261207_{year}_validation.json')
        data = json.loads(report.read_text(encoding='utf-8-sig'))
        if data['run_id'] != RUN or data['year'] != year or data['valid_blocks'] != 15:
            raise ValueError(f'Rapport incomplet : {report}')
        for block in data['blocks']:
            if not block['valid'] or block['raw'] in expected:
                raise ValueError(f'Bloc invalide ou dupliqué : {block["raw"]}')
            expected[block['raw']] = block
    if len(expected) != 75:
        raise ValueError('75 blocs distincts attendus')
    spark = get_spark('r37c_verify_bronze')
    try:
        df = spark.read.format('delta').load(TABLE)
        schema = [(field.name, field.dataType.simpleString()) for field in df.schema.fields]
        time_schema = T.StructType([T.StructField('hourly', T.StructType([
            T.StructField('time', T.ArrayType(T.StringType()))]))])
        result = (df.withColumn('_payload_sha', F.sha2(F.col('payload_json'), 256))
                  .withColumn('_hours', F.size(F.from_json('payload_json', time_schema)['hourly']['time']))
                  .select('landing_object', 'landing_uri', 'run_id', 'source', 'endpoint',
                          'data_type', 'source_model', 'zone_id', 'start_date', 'end_date',
                          'payload_sha256', 'payload_bytes', 'sha256_verified', 'http_status',
                          '_payload_sha', '_hours').collect())
        rows = [r.asDict() for r in result]
        counts = Counter(r['landing_object'] for r in rows)
        if len(rows) != 75 or set(counts) != set(expected) or any(n != 1 for n in counts.values()):
            raise ValueError(f'Perte ou doublon de blocs : lignes={len(rows)}, clés={len(counts)}')
        for r in rows:
            b = expected[r['landing_object']]
            if not (r['run_id'] == RUN and r['source'] == 'open-meteo' and r['endpoint'] == 'archive'
                    and r['data_type'] == 'historical' and r['source_model'] == 'best_match'
                    and r['zone_id'] == b['zone'] and r['start_date'].isoformat() == f"{b['year']}-01-01"
                    and r['end_date'].isoformat() == f"{b['year']}-12-31"
                    and r['landing_uri'] == f"s3a://bronze/{b['raw']}"
                    and r['payload_sha256'] == r['_payload_sha'] == b['sha256']
                    and r['payload_bytes'] == b['bytes'] and r['sha256_verified'] is True
                    and r['http_status'] == 200 and r['_hours'] == b['hours']):
                raise ValueError(f"Incohérence Bronze : {r['landing_object']}")
        hist = spark.sql(f'DESCRIBE HISTORY delta.`{TABLE}`').select('version', 'operation').collect()
        summary = {'table': TABLE, 'schema': schema, 'rows': len(rows),
                   'zones': sorted({r['zone_id'] for r in rows}),
                   'years': dict(sorted(Counter(str(r['start_date'].year) for r in rows).items())),
                   'hours_in_payloads': sum(r['_hours'] for r in rows),
                   'distinct_landing_objects': len(counts), 'sha_verified': len(rows),
                   'history': [r.asDict() for r in hist]}
        print('R37C_BRONZE_RESULT=' + json.dumps(summary, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
