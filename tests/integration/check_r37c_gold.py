"""Contrôles Spark en lecture seule pour Silver et les tables Gold R3.1."""
import argparse
from datetime import date, timedelta
import json

from pyspark.sql import functions as F
from common.spark_session import get_spark
from common.zones import load_zones

SILVER = 's3a://silver/meteo_hourly'
ZONE = 's3a://gold/dim_zone'
DATE = 's3a://gold/dim_date'
FACT = 's3a://gold/fact_meteo_hourly'
KEY = ['zone_id', 'valid_time_utc', 'data_type', 'source_model']


def hist(spark, path):
    return [r.asDict() for r in spark.sql(f'DESCRIBE HISTORY delta.`{path}`')
            .select('version', 'operation').collect()]


def schema(df):
    return [(f.name, f.dataType.simpleString()) for f in df.schema]


def precheck(spark):
    df = spark.read.format('delta').load(SILVER)
    groups = df.groupBy('data_type', 'source_model', 'quality_status').count().collect()
    if len(groups) != 1 or tuple(groups[0]) != ('historical', 'best_match', 'valid', 657360):
        raise ValueError(f'Silver inattendu : {groups}')
    return {'schema': schema(df), 'rows': 657360, 'groups': [r.asDict() for r in groups],
            'history': hist(spark, SILVER)}


def dimensions(spark):
    z = spark.read.format('delta').load(ZONE)
    d = spark.read.format('delta').load(DATE)
    zrows = z.collect()
    expected = {x.zone_id: (x.zone_name, x.latitude, x.longitude, x.region, x.climate_group, x.pilot)
                for x in load_zones()}
    got = {r['zone_id']: tuple(r[x] for x in ('zone_name', 'latitude', 'longitude', 'region', 'climate_group', 'pilot'))
           for r in zrows}
    if len(zrows) != 15 or got != expected or any(r['gold_job'] != 'build_dimensions' or
                                                    r['gold_ingested_at_utc'] is None for r in zrows):
        raise ValueError('Dimension zone non conforme au référentiel')
    rows = d.collect()
    dates = {r['date_key'] for r in rows}
    expected_dates = {date(2021, 1, 1) + timedelta(days=i) for i in range(1826)}
    if len(rows) != 1826 or dates != expected_dates:
        raise ValueError('Dimension date incomplète ou dupliquée')
    for r in rows:
        x = r['date_key']
        if not (r['year'] == x.year and r['quarter'] == (x.month - 1) // 3 + 1 and
                r['month'] == x.month and r['day'] == x.day and
                r['day_of_week'] == (x.isoweekday() % 7) + 1 and
                r['gold_job'] == 'build_dimensions' and r['gold_ingested_at_utc'] is not None):
            raise ValueError(f'Date incohérente {x}')
    return {'dim_zone': {'rows': len(zrows), 'schema': schema(z), 'history': hist(spark, ZONE)},
            'dim_date': {'rows': len(rows), 'min': str(min(dates)), 'max': str(max(dates)),
                         'schema': schema(d), 'history': hist(spark, DATE)}}


def facts(spark):
    s = spark.read.format('delta').load(SILVER)
    f = spark.read.format('delta').load(FACT)
    z = spark.read.format('delta').load(ZONE)
    d = spark.read.format('delta').load(DATE)
    groups = [r.asDict() for r in (f.groupBy('zone_id', F.year('valid_time_utc').alias('year'))
              .agg(F.count('*').alias('rows'), F.countDistinct('valid_time_utc').alias('hours'),
                   F.min('valid_time_utc').alias('first'), F.max('valid_time_utc').alias('last')).collect())]
    expected = {(z.zone_id, y) for z in load_zones() for y in range(2021, 2026)}
    if {(r['zone_id'], r['year']) for r in groups} != expected:
        raise ValueError('Zones ou années Gold manquantes')
    for r in groups:
        y = r['year']; n = 8784 if y == 2024 else 8760
        if r['rows'] != n or r['hours'] != n or str(r['first']) != f'{y}-01-01 00:00:00' or str(r['last']) != f'{y}-12-31 23:00:00':
            raise ValueError(f'Couverture incorrecte : {r}')
    a, b = s.alias('s'), f.alias('f')
    joined = a.join(b, KEY, 'full')
    invalid = F.lit(False)
    for c in s.columns:
        invalid = invalid | ~F.col('s.' + c).eqNullSafe(F.col('f.' + c))
    invalid = invalid | F.col('s.zone_id').isNull() | F.col('f.zone_id').isNull()
    differences = joined.filter(invalid).limit(1).count()
    bad_date = f.filter(~F.col('date_key').eqNullSafe(F.to_date('valid_time_utc'))).limit(1).count()
    bad_zone = f.join(z.select('zone_id'), 'zone_id', 'left_anti').limit(1).count()
    bad_dim_date = f.join(d.select('date_key'), 'date_key', 'left_anti').limit(1).count()
    invalid_type = f.filter(~F.coalesce((F.col('data_type') == 'historical') &
        (F.col('source_model') == 'best_match') & (F.col('quality_status') == 'valid'), F.lit(False))).limit(1).count()
    if any((differences, bad_date, bad_zone, bad_dim_date, invalid_type)):
        raise ValueError('Différence Silver, référence invalide ou type météo inattendu')
    return {'rows': sum(r['rows'] for r in groups), 'schema': schema(f), 'groups': groups,
            'silver_differences': differences, 'orphans_zone': bad_zone, 'orphans_date': bad_dim_date,
            'history': hist(spark, FACT)}


def main():
    p = argparse.ArgumentParser(); p.add_argument('stage', choices=['precheck', 'dimensions', 'facts', 'after_replay'])
    args = p.parse_args()
    spark = get_spark('r37c_gold_' + args.stage)
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        if args.stage == 'after_replay':
            result = {'dimensions': dimensions(spark), 'facts': facts(spark)}
        else:
            result = {'precheck': precheck, 'dimensions': dimensions, 'facts': facts}[args.stage](spark)
        print('R37C_GOLD_RESULT=' + json.dumps(result, ensure_ascii=False, default=str))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
