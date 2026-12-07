"""Profil et étude de labels exclusivement sur les données historiques train UTC."""
import argparse
import json
from pyspark.sql import functions as F
from common.spark_session import get_spark
from machine_learning.features.build_labels import prepare_history, build_labels
from machine_learning.training.split_temporal import assign_temporal_split

TABLE = 's3a://gold/fact_meteo_hourly'
START, END = '2021-01-01 00:00:00', '2024-01-01 00:00:00'


def metrics():
    return [F.count('*').alias('rows'), F.countDistinct('zone_id').alias('zones'),
            F.min('valid_time_utc').alias('first'), F.max('valid_time_utc').alias('last'),
            F.count(F.when(F.col('quality_status') != 'valid', 1)).alias('invalid_quality'),
            F.count(F.when(F.col('wind_gusts_kmh').isNull(), 1)).alias('gust_null'),
            F.count(F.when(F.col('wind_gusts_kmh') < 0, 1)).alias('gust_negative'),
            F.count(F.when(F.isnan('wind_gusts_kmh') | (F.abs(F.col('wind_gusts_kmh')) == float('inf')), 1)).alias('gust_nonfinite'),
            F.count(F.when(F.col('precipitation_mm') >= 10, 1)).alias('rain_ge_10'),
            F.min('wind_gusts_kmh').alias('min'), F.avg('wind_gusts_kmh').alias('mean'),
            F.stddev_samp('wind_gusts_kmh').alias('stddev_sample'), F.max('wind_gusts_kmh').alias('max'),
            F.expr('percentile_approx(wind_gusts_kmh, array(0.5, 0.9, 0.95, 0.975, 0.99, 0.995), 10000)').alias('percentiles')]


def main():
    p = argparse.ArgumentParser(); p.add_argument('mode', choices=['stats', 'candidates'])
    p.add_argument('--thresholds', type=float, nargs='+')
    args = p.parse_args()
    if args.mode == 'candidates' and (not args.thresholds or len(args.thresholds) > 3):
        p.error('Fournir 1 à 3 seuils')
    spark = get_spark('r37d3_train_' + args.mode)
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        fact = spark.read.format('delta').load(TABLE)
        # Filtrer AVANT les calculs et la validation des clés ; pas d'agrégat sur les autres années.
        train = fact.filter((F.col('valid_time_utc') >= F.lit(START).cast('timestamp')) &
            (F.col('valid_time_utc') < F.lit(END).cast('timestamp')) &
            (F.col('data_type') == 'historical') & (F.col('source_model') == 'best_match'))
        if args.mode == 'stats':
            global_stats = train.agg(*metrics()).first().asDict()
            per_year = [r.asDict() for r in train.groupBy(F.year('valid_time_utc').alias('year'))
                        .agg(*metrics()).orderBy('year').collect()]
            per_zone = [r.asDict() for r in train.groupBy('zone_id').agg(*metrics()).orderBy('zone_id').collect()]
            result = {'period_start_inclusive': START, 'period_end_exclusive': END,
                      'percentile_order': [0.5, 0.9, 0.95, 0.975, 0.99, 0.995],
                      'global': global_stats, 'by_year': per_year, 'by_zone': per_zone}
        else:
            history = prepare_history(train).cache()
            counts = []
            for threshold in args.thresholds:
                events = {r['zone_id']: r.asDict() for r in history.groupBy('zone_id').agg(
                    F.count('*').alias('observations'),
                    F.count(F.when(F.col('wind_gusts_kmh').isNotNull(), 1)).alias('valid_gusts'),
                    F.count(F.when(F.col('wind_gusts_kmh') >= threshold, 1)).alias('gust_ge_threshold')).collect()}
                labeled = assign_temporal_split(build_labels(history, threshold, 10.0))
                rows = labeled.groupBy('zone_id', 'split').agg(F.count('*').alias('rows'),
                    F.count(F.when(F.col('label') == 1, 1)).alias('positive'),
                    F.count(F.when(F.col('label') == 0, 1)).alias('negative'),
                    F.count(F.when(F.col('label').isNull(), 1)).alias('unknown')).collect()
                counts.append({'threshold_kmh': threshold, 'events_by_zone': list(events.values()),
                               'labels_by_zone_and_split': [r.asDict() for r in rows]})
            history.unpersist()
            result = {'period_start_inclusive': START, 'period_end_exclusive': END,
                      'rain_threshold_mm_h': 10.0, 'candidates': counts}
        print('R37D3_RESULT=' + json.dumps(result, ensure_ascii=False, default=str))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
