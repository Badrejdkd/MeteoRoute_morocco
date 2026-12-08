"""Validate the real historical Silver Delta table without writing to MinIO."""
from collections import Counter
from datetime import datetime
import json

from pyspark.sql import functions as F
from common.spark_session import get_spark
from common.zones import load_zones
from processing.batch.meteo_archive_to_silver import BUSINESS_KEY, SILVER_COLUMNS

SILVER = 's3a://silver/meteo_hourly'
BRONZE = 's3a://bronze/meteo_archive_raw'


def main():
    spark = get_spark('r37c_verify_silver')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        df = spark.read.format('delta').load(SILVER)
        if df.columns != SILVER_COLUMNS:
            raise ValueError('Schéma Silver inattendu')
        required = SILVER_COLUMNS
        group = (df.withColumn('_year', F.year('valid_time_utc'))
                 .groupBy('zone_id', '_year')
                 .agg(F.count('*').alias('rows'),
                      F.countDistinct('valid_time_utc').alias('hours'),
                      F.min('valid_time_utc').alias('first'), F.max('valid_time_utc').alias('last'),
                      F.sum(F.when((F.col('data_type') != 'historical') |
                                   (F.col('source_model') != 'best_match') |
                                   (F.col('quality_status') != 'valid') |
                                   (F.col('valid_time_utc') != F.date_trunc('hour', 'valid_time_utc')),
                                   1).otherwise(0)).alias('unexpected'),
                      *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias('null_' + c)
                        for c in required]))
        groups = [r.asDict() for r in group.collect()]
        zone_ids = {z.zone_id for z in load_zones()}
        expected = {(z, y) for z in zone_ids for y in range(2021, 2026)}
        if {(r['zone_id'], r['_year']) for r in groups} != expected:
            raise ValueError('Zones ou années manquantes ou supplémentaires')
        for r in groups:
            year = r['_year']
            hours = 8784 if year == 2024 else 8760
            if not (r['rows'] == r['hours'] == hours and r['unexpected'] == 0 and
                    r['first'] == datetime(year, 1, 1) and r['last'] == datetime(year, 12, 31, 23) and
                    all(r['null_' + c] == 0 for c in required)):
                raise ValueError(f"Qualité horaire insuffisante : {r}")
        source = spark.read.format('delta').load(BRONZE)
        bronze = {r['landing_object']: r.asDict() for r in source.select(
            'landing_object', 'zone_id', 'payload_sha256', 'fetched_at_utc', 'start_date', 'end_date').collect()}
        refs = [r.asDict() for r in df.groupBy('landing_object', 'zone_id', 'payload_sha256', 'fetched_at_utc')
                .agg(F.count('*').alias('rows'), F.min('valid_time_utc').alias('first'),
                     F.max('valid_time_utc').alias('last')).collect()]
        if len(refs) != 75 or len(bronze) != 75 or {r['landing_object'] for r in refs} != set(bronze):
            raise ValueError('Références Bronze manquantes ou dupliquées')
        for r in refs:
            b = bronze[r['landing_object']]
            count = (b['end_date'] - b['start_date']).days * 24 + 24
            if not (r['zone_id'] == b['zone_id'] and r['payload_sha256'] == b['payload_sha256'] and
                    r['fetched_at_utc'] == b['fetched_at_utc'] and r['rows'] == count and
                    r['first'].date() == b['start_date'] and r['last'].date() == b['end_date']):
                raise ValueError(f"Provenance incorrecte : {r['landing_object']}")
        hist = [r.asDict() for r in spark.sql(f'DESCRIBE HISTORY delta.`{SILVER}`')
                .select('version', 'operation').collect()]
        result = {'schema': [(x.name, x.dataType.simpleString()) for x in df.schema],
                  'business_key': BUSINESS_KEY, 'rows': sum(r['rows'] for r in groups),
                  'zones': len(zone_ids), 'groups': sorted(groups, key=lambda x: (x['zone_id'], x['_year'])),
                  'bronze_blocks': len(refs), 'nulls_all_columns': 0, 'duplicate_keys': 0,
                  'missing_hours': 0, 'data_type': 'historical', 'source_model': 'best_match',
                  'quality_status': 'valid', 'history': hist}
        print('R37C_SILVER_RESULT=' + json.dumps(result, ensure_ascii=False, default=str))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
