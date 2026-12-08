"""Vérifications Spark en lecture seule des publications R3.2 réelles."""
import argparse
import json
from functools import reduce
import operator

from pyspark.sql import functions as F, Window
from common.spark_session import get_spark
from common.zones import load_zones

FACT = 's3a://gold/fact_meteo_hourly'
ZONE = 's3a://gold/dim_zone'
DATE = 's3a://gold/dim_date'
KPI = 's3a://gold/kpi_meteo_period'
CUBE = 's3a://gold/cube_meteo_monthly'


def schema(df):
    return [(f.name, f.dataType.simpleString()) for f in df.schema]


def history(spark, path):
    return [r.asDict() for r in spark.sql(f'DESCRIBE HISTORY delta.`{path}`')
            .select('version', 'operation').collect()]


def precheck(spark):
    result = {}
    for path, expected in [(ZONE, 15), (DATE, 1826), (FACT, 657360)]:
        df = spark.read.format('delta').load(path)
        count = df.count()
        if count != expected:
            raise ValueError(f'{path}: {count} lignes')
        result[path] = {'rows': count, 'history': history(spark, path)}
    return result


def kpis(spark):
    fact = spark.read.format('delta').load(FACT)
    out = spark.read.format('delta').load(KPI)
    runs = out.groupBy('run_id', 'source_model', 'threshold_mm_per_hour', 'gold_job').count().collect()
    if len(runs) != 1 or runs[0]['source_model'] != 'best_match' or runs[0]['threshold_mm_per_hour'] != 10.0 or runs[0]['gold_job'] != 'build_kpis' or not runs[0]['run_id']:
        raise ValueError(f'Run KPI ou métadonnées inattendus : {runs}')
    w = Window.partitionBy('zone_id').orderBy('valid_time_utc')
    base = (fact.filter((F.col('data_type') == 'historical') & (F.col('source_model') == 'best_match'))
            .select('zone_id', 'valid_time_utc', 'date_key', 'precipitation_mm', 'wind_gusts_kmh', 'quality_status')
            .withColumn('_prev_time', F.lag('valid_time_utc').over(w))
            .withColumn('_prev_rain', F.lag('precipitation_mm').over(w)))
    base = base.withColumn('_start', (F.col('precipitation_mm') >= 10) &
        ~F.coalesce((F.unix_timestamp('valid_time_utc') - F.unix_timestamp('_prev_time') == 3600) &
                    (F.col('_prev_rain') >= 10), F.lit(False)))
    periods = (base.withColumn('period_type', F.lit('day')).withColumn('period_start', F.col('date_key'))
               .unionByName(base.withColumn('period_type', F.lit('month'))
                            .withColumn('period_start', F.trunc('date_key', 'month'))))
    expected = periods.groupBy('period_type', 'period_start', 'zone_id').agg(
        F.count('*').alias('_count'), F.sum(F.when(F.col('precipitation_mm') >= 10, 1).otherwise(0)).alias('_intense'),
        F.sum(F.when(F.col('_start'), 1).otherwise(0)).alias('_episodes'),
        F.sum('precipitation_mm').alias('_rain'), F.max('wind_gusts_kmh').alias('_gust'))
    joined = expected.join(out, ['period_type', 'period_start', 'zone_id'], 'full')
    n = F.col('_count')
    bad = (n.isNull() | F.col('run_id').isNull() | (F.col('observed_hours') != n) |
           (F.col('quality_valid_hours') != n) | (F.col('valid_precip_hours') != n) |
           (F.col('valid_gust_hours') != n) | (F.col('expected_hours') != n) |
           (F.col('intense_hours') != F.col('_intense')) |
           (F.col('intense_episodes_started') != F.col('_episodes')) |
           (F.abs(F.col('precip_sum_mm') - F.col('_rain')) > 1e-7) |
           (F.col('max_gust_kmh') != F.col('_gust')) |
           (F.col('concerned_zones') != F.when(F.col('_intense') > 0, 1).otherwise(0)) |
           (F.abs(F.col('observation_coverage') - 1) > 1e-12) |
           (F.abs(F.col('precip_coverage') - 1) > 1e-12) |
           (F.abs(F.col('intense_frequency') - F.col('_intense') / n) > 1e-12) |
           (F.abs(F.col('episodes_per_24_valid_hours') - 24 * F.col('_episodes') / n) > 1e-12))
    if joined.filter(F.coalesce(bad, F.lit(True))).limit(1).count():
        raise ValueError('KPI et agrégations indépendantes diffèrent')
    key = ['run_id', 'period_type', 'period_start', 'zone_id', 'source_model', 'threshold_mm_per_hour']
    if out.groupBy(*key).count().filter('count != 1').limit(1).count():
        raise ValueError('Clés KPI dupliquées')
    nulls = out.filter(reduce(operator.or_, [F.col(c).isNull() for c in out.columns])).limit(1).count()
    if nulls:
        raise ValueError('NULL inattendu dans KPI complet')
    counts = {r['period_type']: r['count'] for r in out.groupBy('period_type').count().collect()}
    if counts != {'day': 27390, 'month': 900}:
        raise ValueError(f'Effectifs inattendus : {counts}')
    crossing = base.filter((F.col('precipitation_mm') >= 10) & (F.col('_prev_rain') >= 10) &
        (F.unix_timestamp('valid_time_utc') - F.unix_timestamp('_prev_time') == 3600))
    boundaries = crossing.agg(F.sum(F.when(F.to_date('valid_time_utc') != F.to_date('_prev_time'), 1).otherwise(0)).alias('day'),
        F.sum(F.when(F.trunc('valid_time_utc', 'month') != F.trunc('_prev_time', 'month'), 1).otherwise(0)).alias('month')).first().asDict()
    return {'schema': schema(out), 'run': runs[0].asDict(), 'period_counts': counts,
            'boundary_continuations': boundaries, 'comparison_mismatches': 0,
            'distinct_days': out.filter("period_type='day'").select('period_start').distinct().count(),
            'distinct_months': out.filter("period_type='month'").select('period_start').distinct().count(),
            'history': history(spark, KPI)}


def cube(spark):
    out = spark.read.format('delta').load(CUBE)
    runs = out.groupBy('run_id', 'source_model', 'threshold_mm_per_hour', 'gold_job').count().collect()
    if len(runs) != 1 or not runs[0]['run_id'] or runs[0]['source_model'] != 'best_match' or runs[0]['threshold_mm_per_hour'] != 10 or runs[0]['gold_job'] != 'cube_spark_sql':
        raise ValueError(f'Run cube inattendu : {runs}')
    fact = spark.read.format('delta').load(FACT)
    base = (fact.filter((F.col('data_type') == 'historical') & (F.col('source_model') == 'best_match'))
            .select(F.trunc('date_key', 'month').alias('period_start'), 'zone_id', 'precipitation_mm')
            .withColumn('intensity_class', F.when(F.col('precipitation_mm') >= 10, 'intense')
                        .otherwise('below_threshold')).cache())
    dimensions = ['period_start', 'zone_id', 'intensity_class']
    results = []
    for gid in range(8):
        selected = [name for i, name in enumerate(dimensions) if not (gid & (1 << (2 - i)))]
        aggregate = base.groupBy(*selected).agg(F.count('*').alias('_observed'),
            F.sum(F.when(F.col('precipitation_mm') >= 10, 1).otherwise(0)).alias('_intense'),
            F.sum('precipitation_mm').alias('_rain'),
            F.countDistinct(F.when(F.col('precipitation_mm') >= 10, F.col('zone_id'))).alias('_zones'))
        for name in dimensions:
            if name not in selected:
                aggregate = aggregate.withColumn(name, F.lit(None).cast('date' if name == 'period_start' else 'string'))
        results.append(aggregate.withColumn('grouping_id', F.lit(gid).cast('long'))
                       .select(*dimensions, 'grouping_id', '_observed', '_intense', '_rain', '_zones'))
    expected = reduce(lambda a, b: a.unionByName(b), results)
    left, right = expected.alias('e'), out.alias('o')
    join = reduce(operator.and_, [F.col('e.' + c).eqNullSafe(F.col('o.' + c))
                                 for c in dimensions + ['grouping_id']])
    joined = left.join(right, join, 'full')
    bad = (F.col('e._observed').isNull() | F.col('o.observed_hours').isNull() |
           (F.col('e._observed') != F.col('o.observed_hours')) |
           (F.col('e._observed') != F.col('o.valid_precip_hours')) |
           (F.col('e._intense') != F.col('o.intense_hours')) |
           (F.col('e._zones') != F.col('o.concerned_zones')) |
           (F.abs(F.col('e._rain') - F.col('o.precip_sum_mm')) >
            1e-6 + F.abs(F.col('e._rain')) * 1e-10))
    if joined.filter(F.coalesce(bad, F.lit(True))).limit(1).count():
        raise ValueError('Différence entre CUBE et GROUP BY indépendants')
    key = ['run_id', *dimensions, 'grouping_id']
    if out.groupBy(*key).count().filter('count != 1').limit(1).count():
        raise ValueError('Clé cube dupliquée')
    shapes = out.groupBy('grouping_id').count().orderBy('grouping_id').collect()
    classes = [r[0] for r in out.select('intensity_class').distinct().collect()]
    grand_total = [r.asDict() for r in out.filter(F.col('grouping_id') == 7).select(
        'observed_hours', 'intense_hours', 'precip_sum_mm', 'concerned_zones').collect()]
    base.unpersist()
    return {'schema': schema(out), 'run': runs[0].asDict(), 'grouping_counts': [r.asDict() for r in shapes],
            'classes_including_subtotal_null': classes, 'independent_group_by_mismatches': 0,
            'grand_total': grand_total, 'history': history(spark, CUBE)}


def summary(spark):
    result = {}
    for name, path in [('kpi', KPI), ('cube', CUBE)]:
        df = spark.read.format('delta').load(path)
        critical = ['run_id', 'source_model', 'threshold_mm_per_hour', 'gold_ingested_at_utc', 'gold_job']
        nulls = df.agg(*[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in critical]).first().asDict()
        if any(nulls.values()):
            raise ValueError(f'Métadonnées nulles : {name} {nulls}')
        result[name] = {'critical_metadata_nulls': nulls}
    kpi = spark.read.format('delta').load(KPI)
    result['kpi']['sample'] = [r.asDict() for r in kpi.filter(
        (F.col('zone_id') == 'CAS') & (F.col('period_type') == 'day') &
        (F.col('period_start') == F.lit('2021-01-01').cast('date'))).select(
        'zone_id', 'period_start', 'observed_hours', 'intense_hours', 'intense_episodes_started',
        'precip_sum_mm', 'max_gust_kmh', 'intense_frequency').collect()]
    return result


def main():
    p = argparse.ArgumentParser(); p.add_argument('stage', choices=['precheck', 'kpis', 'cube', 'summary'])
    args = p.parse_args(); spark = get_spark('r32_real_' + args.stage)
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        result = {'precheck': precheck, 'kpis': kpis, 'cube': cube, 'summary': summary}[args.stage](spark)
        print('R32_REAL_RESULT=' + json.dumps(result, ensure_ascii=False, default=str))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
