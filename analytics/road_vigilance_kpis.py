"""Agrégations causales de vigilance historique et exposition spatiale potentielle.

Fonctions Spark pures : aucune lecture, publication ni sélection de snapshot implicite.
L'appelant doit fournir un run complet, un snapshot et un rayon déjà vérifiés.
"""
import math

from pyspark.sql import functions as F

from analytics.gold_utils import validate_keys, set_utc


def road_vigilance_periods(vigilance, weather, bridge, *, run_id, snapshot_sha256, radius_km):
    """Retourne (zone_période, période_totale), sans jointure routes × heures.

    Une zone est signalée pendant une période si au moins une de ses décisions
    horaires est positive. La pluie et les rafales résument les observations aux
    seules heures de décision signalées ; les cumuls multi-zones sont des sommes
    de zone-heures, jamais une hauteur de pluie régionale.
    """
    if not run_id or not snapshot_sha256 or not math.isfinite(radius_km) or radius_km <= 0:
        raise ValueError('Run, snapshot et rayon positifs requis')
    set_utc(vigilance.sparkSession)
    v = vigilance.filter(F.col('run_id') == run_id)
    if not v.limit(1).count():
        raise ValueError('Run de vigilance vide ou absent')
    validate_keys(v, ['run_id', 'zone_id', 'decision_time_utc'])
    invalid = (~F.col('data_type').eqNullSafe(F.lit('historical_replay')) |
               ~F.col('decision_threshold').eqNullSafe(F.lit(0.3)) |
               ~F.col('weather_source_model').eqNullSafe(F.lit('best_match')) |
               F.col('positive_probability').isNull() | F.isnan('positive_probability') |
               ~F.col('positive_probability').between(0., 1.) |
               ~F.col('predicted_class').eqNullSafe((F.col('positive_probability') >= 0.3).cast('int')))
    if v.filter(F.coalesce(invalid, F.lit(True))).limit(1).count():
        raise ValueError('Run de vigilance incohérent')
    roads = bridge.filter((F.col('snapshot_sha256') == snapshot_sha256) &
                          (F.col('buffer_radius_km') == float(radius_km)))
    validate_keys(roads, ['zone_id', 'road_segment_id', 'snapshot_sha256', 'buffer_radius_km'])
    if not roads.limit(1).count() or roads.filter(~F.col('quality_status').eqNullSafe(F.lit('valid'))).limit(1).count():
        raise ValueError('Pont absent ou invalide')
    w = weather.filter((F.col('data_type') == 'historical') & (F.col('source_model') == 'best_match'))
    validate_keys(w, ['zone_id', 'valid_time_utc'])
    hourly = (v.select('zone_id', 'decision_time_utc', 'predicted_class')
        .join(w.select('zone_id', F.col('valid_time_utc').alias('decision_time_utc'),
                       'precipitation_mm', 'wind_gusts_kmh', 'quality_status'),
              ['zone_id', 'decision_time_utc'], 'left'))
    if hourly.filter(F.col('quality_status').isNull()).limit(1).count():
        raise ValueError('Observation historique absente pour une décision')
    daily = hourly.withColumn('period_type', F.lit('day')).withColumn('period_start', F.to_date('decision_time_utc'))
    monthly = hourly.withColumn('period_type', F.lit('month')).withColumn('period_start', F.trunc('decision_time_utc', 'month'))
    flag = F.col('predicted_class') == 1
    valid = F.col('quality_status') == 'valid'
    rain = F.col('precipitation_mm')
    gust = F.col('wind_gusts_kmh')
    valid_rain = valid & rain.isNotNull() & ~F.isnan(rain) & (rain >= 0) & (rain != float('inf'))
    valid_gust = valid & gust.isNotNull() & ~F.isnan(gust) & (gust >= 0) & (gust != float('inf'))
    z = daily.unionByName(monthly).groupBy('period_type', 'period_start', 'zone_id').agg(
        F.count('*').alias('decision_hours'),
        F.sum(F.when(flag, 1).otherwise(0)).cast('long').alias('vigilance_hours'),
        F.count(F.when(flag & valid_rain, 1)).alias('valid_precip_vigilance_hours'),
        F.count(F.when(flag & valid_gust, 1)).alias('valid_gust_vigilance_hours'),
        F.sum(F.when(flag & valid_rain, rain)).alias('precip_sum_vigilance_mm'),
        F.max(F.when(flag & valid_gust, gust)).alias('max_gust_vigilance_kmh'))
    per_zone = roads.groupBy('zone_id').agg(F.countDistinct('road_segment_id').alias('road_segments_in_buffer'))
    z = (z.join(per_zone, 'zone_id', 'left')
         .withColumn('road_segments_in_buffer', F.coalesce('road_segments_in_buffer', F.lit(0)).cast('long'))
         .withColumn('exposed_segments', F.when(F.col('vigilance_hours') > 0,
                                               F.col('road_segments_in_buffer')).otherwise(F.lit(0)).cast('long')))
    totals = z.groupBy('period_type', 'period_start').agg(
        F.sum(F.when(F.col('vigilance_hours') > 0, 1).otherwise(0)).cast('long').alias('zones_in_vigilance'),
        F.sum('vigilance_hours').alias('zone_vigilance_hours'),
        F.sum('precip_sum_vigilance_mm').alias('precip_sum_vigilance_zone_mm'),
        F.max('max_gust_vigilance_kmh').alias('max_gust_vigilance_kmh'))
    exposed = (z.filter(F.col('vigilance_hours') > 0).select('period_type', 'period_start', 'zone_id')
        .join(roads.select('zone_id', 'road_segment_id'), 'zone_id')
        .groupBy('period_type', 'period_start')
        .agg(F.countDistinct('road_segment_id').alias('exposed_segments_distinct')))
    all_roads = roads.agg(F.countDistinct('road_segment_id').alias('road_segments_distinct'))
    total = (totals.join(exposed, ['period_type', 'period_start'], 'left').crossJoin(all_roads)
             .withColumn('exposed_segments_distinct', F.coalesce('exposed_segments_distinct', F.lit(0)).cast('long')))
    def provenance(df):
        return (df.withColumn('vigilance_run_id', F.lit(run_id))
                .withColumn('snapshot_sha256', F.lit(snapshot_sha256))
                .withColumn('buffer_radius_km', F.lit(float(radius_km))))
    return provenance(z), provenance(total)
