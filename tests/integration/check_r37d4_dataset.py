"""Contrôle indépendant en lecture seule du dataset ML train/validation réel."""
import json
from functools import reduce
import operator
from pyspark.sql import functions as F, Window
from common.spark_session import get_spark
from machine_learning.features.build_features import NUMERIC_FEATURES, CATEGORICAL_FEATURES

PATH = 's3a://gold/ml_r37d3_train_validation_20261207'
FACT = 's3a://gold/fact_meteo_hourly'
WEATHER = ['temperature_c', 'relative_humidity_pct', 'precipitation_mm', 'wind_speed_kmh', 'wind_gusts_kmh']


def main():
    spark = get_spark('r37d4_validate')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        features = NUMERIC_FEATURES + CATEGORICAL_FEATURES
        forbidden = ['label', 'future', 'horizon', 'split', 'threshold']
        if any(any(term in name for term in forbidden) for name in features):
            raise ValueError('Variable future dans la liste de features')
        df = spark.read.format('delta').load(PATH).cache()
        counts = [r.asDict() for r in df.groupBy('split', 'zone_id').agg(
            F.count('*').alias('rows'), F.sum('label').alias('positive'),
            F.min('valid_time_utc').alias('first'), F.max('valid_time_utc').alias('last')).orderBy('split', 'zone_id').collect()]
        summaries = [r.asDict() for r in df.groupBy('split').agg(F.count('*').alias('rows'),
            F.sum('label').alias('positive'), F.min('valid_time_utc').alias('first'),
            F.max('valid_time_utc').alias('last')).orderBy('split').collect()]
        invalid = (~F.col('split').isin('train', 'validation') | ~F.col('label').isin(0, 1) |
            ~F.col('training_eligible').eqNullSafe(F.lit(True)) | (F.col('feature_missing_count') != 0) |
            ~F.col('data_type').eqNullSafe(F.lit('historical')) | ~F.col('source_model').eqNullSafe(F.lit('best_match')) |
            ~F.col('precip_threshold_mm').eqNullSafe(F.lit(10.0)) | ~F.col('gust_threshold_kmh').eqNullSafe(F.lit(50.0)) |
            ~F.col('label_horizon_end_utc').eqNullSafe(F.col('valid_time_utc') + F.expr('INTERVAL 3 HOURS')) |
            ((F.col('split') == 'train') & ((F.col('valid_time_utc') < '2021-01-01') | (F.col('label_horizon_end_utc') >= '2024-01-01'))) |
            ((F.col('split') == 'validation') & ((F.col('valid_time_utc') < '2024-01-01') | (F.col('label_horizon_end_utc') >= '2025-01-01'))))
        for c in NUMERIC_FEATURES:
            col = F.col(c).cast('double')
            invalid = invalid | col.isNull() | F.isnan(col) | (F.abs(col) == float('inf'))
        for c in CATEGORICAL_FEATURES:
            invalid = invalid | F.col(c).isNull()
        if df.filter(F.coalesce(invalid, F.lit(True))).limit(1).count():
            raise ValueError('Split, caractéristiques ou seuils invalides')
        if df.groupBy('zone_id', 'valid_time_utc', 'source_model').count().filter('count > 1').limit(1).count():
            raise ValueError('Clé dupliquée')
        source = (spark.read.format('delta').load(FACT).filter(
            (F.col('valid_time_utc') >= '2021-01-01') & (F.col('valid_time_utc') < '2025-01-01') &
            (F.col('data_type') == 'historical') & (F.col('source_model') == 'best_match') &
            (F.col('quality_status') == 'valid')).select('zone_id', 'valid_time_utc', *WEATHER))
        w = Window.partitionBy('zone_id').orderBy('valid_time_utc')
        ordered = source
        for i in (1, 2, 3):
            ordered = (ordered.withColumn(f'_future_time_{i}', F.lead('valid_time_utc', i).over(w))
                       .withColumn(f'_future_rain_{i}', F.lead('precipitation_mm', i).over(w))
                       .withColumn(f'_future_gust_{i}', F.lead('wind_gusts_kmh', i).over(w)))
        for i in (1, 3, 6):
            ordered = ordered.withColumn(f'_past_time_{i}', F.lag('valid_time_utc', i).over(w))
            for c in WEATHER:
                ordered = ordered.withColumn(f'_past_{c}_{i}', F.lag(c, i).over(w))
        rolling = Window.partitionBy('zone_id').orderBy(F.col('valid_time_utc').cast('long')).rangeBetween(-21600, -3600)
        for c in WEATHER:
            ordered = ordered.withColumn('_avg_' + c, F.avg(c).over(rolling))
        ordered = (ordered.withColumn('_rain_sum', F.sum('precipitation_mm').over(rolling))
                   .withColumn('_gust_max', F.max('wind_gusts_kmh').over(rolling)))
        joined = df.alias('d').join(ordered.alias('s'), ['zone_id', 'valid_time_utc'], 'left')
        rain = reduce(operator.or_, [F.col(f's._future_rain_{i}') >= 10 for i in (1, 2, 3)])
        gust = reduce(operator.or_, [F.col(f's._future_gust_{i}') >= 50 for i in (1, 2, 3)])
        bad = F.col('s.temperature_c').isNull() | ~F.col('d.label').eqNullSafe((rain | gust).cast('int'))
        for i in (1, 2, 3):
            bad = bad | ~F.col(f's._future_time_{i}').eqNullSafe(F.col('valid_time_utc') + F.expr(f'INTERVAL {i} HOURS'))
        for c in WEATHER:
            bad = bad | ~F.col('d.' + c).eqNullSafe(F.col('s.' + c))
            for i in (1, 3, 6):
                bad = bad | ~F.col(f's._past_time_{i}').eqNullSafe(F.col('valid_time_utc') - F.expr(f'INTERVAL {i} HOURS'))
                bad = bad | ~F.col(f'd.{c}_lag_{i}h').eqNullSafe(F.col(f's._past_{c}_{i}'))
        rolling_map = {'precipitation_sum_past_6h': '_rain_sum', 'precipitation_avg_past_6h': '_avg_precipitation_mm',
                       'temperature_avg_past_6h': '_avg_temperature_c', 'humidity_avg_past_6h': '_avg_relative_humidity_pct',
                       'wind_speed_avg_past_6h': '_avg_wind_speed_kmh', 'gust_max_past_6h': '_gust_max'}
        for actual, expect in rolling_map.items():
            bad = bad | (F.abs(F.col('d.' + actual) - F.col('s.' + expect)) > 1e-8)
        bad = bad | (F.col('d.hour_utc') != F.hour('valid_time_utc')) | (F.col('d.day_of_week_utc') != F.dayofweek('valid_time_utc')) | (F.col('d.month_utc') != F.month('valid_time_utc'))
        if joined.filter(F.coalesce(bad, F.lit(True))).limit(1).count():
            raise ValueError('Features ou labels non conformes au fait source')
        classification = joined.filter((F.col('d.split') == 'train') & (F.col('d.label') == 1)).agg(
            F.count(F.when(rain & ~gust, 1)).alias('rain_only'),
            F.count(F.when(gust & ~rain, 1)).alias('gust_only'),
            F.count(F.when(rain & gust, 1)).alias('rain_and_gust')).first().asDict()
        h = [r.asDict() for r in spark.sql(f'DESCRIBE HISTORY delta.`{PATH}`').select('version', 'operation').collect()]
        print('R37D4_RESULT=' + json.dumps({'schema': [(x.name, x.dataType.simpleString()) for x in df.schema],
            'numeric_features': NUMERIC_FEATURES, 'categorical_features': CATEGORICAL_FEATURES,
            'summary': summaries, 'zones': counts, 'positive_event_types_train': classification,
            'source_and_feature_mismatch': 0, 'duplicate_keys': 0, 'history': h}, default=str))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
