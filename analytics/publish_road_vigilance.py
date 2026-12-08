"""Publie un run neuf d'exposition historique après validation des sources."""
import argparse
from datetime import datetime, timezone
import math
import re

from pyspark import StorageLevel
from pyspark.sql import functions as F
from common import storage
from common.spark_session import get_spark
from analytics.gold_utils import validate_keys
from analytics.road_vigilance_kpis import road_vigilance_periods
from machine_learning.inference.build_fact_vigilance import read_complete_run

VIGILANCE_RUN = 'r37d7_20261207_full_01'
KPI_RUN = 'f1d652375c584ee7ad2d0c4c1037cae9'
SNAPSHOT_PATTERN = re.compile(r'^[a-f0-9]{64}$')


def paths(run):
    if not re.fullmatch(r'[A-Za-z0-9_]{8,100}', run):
        raise ValueError('run_id invalide')
    base = 's3a://gold/kpi_vigilance_road/' + run
    return base + '/zone', base + '/period', base + '/manifest'


def same(left, right):
    return not (left.exceptAll(right.select(*left.columns)).limit(1).count() or
                right.select(*left.columns).exceptAll(left).limit(1).count())


def publish(spark, run, snapshot, radius, bridge_version):
    zone_path, period_path, marker_path = paths(run)
    if not SNAPSHOT_PATTERN.fullmatch(snapshot) or not math.isfinite(radius) or radius <= 0 or bridge_version < 0:
        raise ValueError('Snapshot, rayon ou version invalides')
    prefix = 'kpi_vigilance_road/' + run + '/'
    if storage.client().list_objects_v2(Bucket='gold', Prefix=prefix, MaxKeys=1).get('KeyCount', 0):
        raise ValueError('Ce préfixe a déjà servi ; conserver les objets et choisir un nouveau run_id')
    bridge = spark.read.format('delta').option('versionAsOf', bridge_version).load('s3a://gold/bridge_zone_road')
    selected = bridge.filter((F.col('snapshot_sha256') == snapshot) & (F.col('buffer_radius_km') == radius))
    expected_zones = {r.zone_id for r in spark.read.format('delta').load('s3a://gold/dim_zone').select('zone_id').collect()}
    zones = {r.zone_id for r in selected.select('zone_id').distinct().collect()}
    if len(expected_zones) != 15 or zones != expected_zones:
        raise ValueError('Couverture du pont différente des 15 zones Gold')
    facts = read_complete_run(spark, 's3a://gold/fact_vigilance',
                              's3a://gold/fact_vigilance_manifest', VIGILANCE_RUN)
    weather = (spark.read.format('delta').option('versionAsOf', 1).load('s3a://gold/fact_meteo_hourly')
               .filter((F.col('valid_time_utc') >= F.lit('2025-01-01').cast('timestamp')) &
                       (F.col('valid_time_utc') < F.lit('2026-01-01').cast('timestamp'))))
    zone, period = road_vigilance_periods(facts, weather, selected, run_id=VIGILANCE_RUN,
                                          snapshot_sha256=snapshot, radius_km=radius)
    kpi = (spark.read.format('delta').option('versionAsOf', 0).load('s3a://gold/kpi_meteo_period')
           .filter((F.col('run_id') == KPI_RUN) & (F.col('source_model') == 'best_match') &
                   (F.col('threshold_mm_per_hour') == 10.0))
           .select('period_type', 'period_start', 'zone_id',
                   F.col('observed_hours').alias('weather_observed_hours'),
                   F.col('intense_hours').alias('weather_intense_hours'),
                   F.col('precip_sum_mm').alias('weather_precip_sum_mm'),
                   F.col('max_gust_kmh').alias('weather_max_gust_kmh')))
    validate_keys(kpi, ['period_type', 'period_start', 'zone_id'])
    zone = (zone.join(kpi, ['period_type', 'period_start', 'zone_id'], 'left')
            .withColumn('weather_kpi_run_id', F.lit(KPI_RUN)).withColumn('run_id', F.lit(run))
            .persist(StorageLevel.MEMORY_AND_DISK))
    period = (period.withColumn('weather_kpi_run_id', F.lit(KPI_RUN)).withColumn('run_id', F.lit(run))
              .persist(StorageLevel.MEMORY_AND_DISK))
    zone_keys = ['run_id', 'period_type', 'period_start', 'zone_id']
    period_keys = ['run_id', 'period_type', 'period_start']
    validate_keys(zone, zone_keys)
    validate_keys(period, period_keys)
    if zone.filter(F.col('weather_observed_hours').isNull()).limit(1).count():
        raise ValueError('KPI météo absent pour une zone ou période')
    nzone, nperiod = zone.count(), period.count()
    if not nzone or not nperiod:
        raise ValueError('Indicateurs vides')
    zone.write.format('delta').mode('errorifexists').save(zone_path)
    period.write.format('delta').mode('errorifexists').save(period_path)
    if not same(zone, spark.read.format('delta').load(zone_path)) or not same(period, spark.read.format('delta').load(period_path)):
        raise ValueError('Relecture des indicateurs incohérente ; aucun marqueur publié')
    marker = spark.createDataFrame([(run, 'complete', snapshot, float(radius), int(bridge_version),
        VIGILANCE_RUN, KPI_RUN, 's3a://gold/fact_meteo_hourly@delta-version=1', nzone, nperiod,
        datetime.now(timezone.utc))], 'run_id string, status string, snapshot_sha256 string, buffer_radius_km double, '
        'bridge_delta_version long, vigilance_run_id string, weather_kpi_run_id string, weather_provenance string, zone_rows long, period_rows long, published_at_utc timestamp')
    marker.write.format('delta').mode('errorifexists').save(marker_path)
    print('ROAD_PUBLISHED', run, 'zone_rows', nzone, 'period_rows', nperiod, flush=True)
    zone.unpersist(); period.unpersist()


def verify(spark, run):
    zone_path, period_path, marker_path = paths(run)
    marker = spark.read.format('delta').load(marker_path).filter(F.col('run_id') == run).collect()
    if (len(marker) != 1 or marker[0].status != 'complete' or marker[0].vigilance_run_id != VIGILANCE_RUN
            or marker[0].weather_kpi_run_id != KPI_RUN):
        raise ValueError('Manifeste absent ou incohérent')
    zone = spark.read.format('delta').load(zone_path)
    period = spark.read.format('delta').load(period_path)
    validate_keys(zone, ['run_id', 'period_type', 'period_start', 'zone_id'])
    validate_keys(period, ['run_id', 'period_type', 'period_start'])
    if zone.count() != marker[0].zone_rows or period.count() != marker[0].period_rows:
        raise ValueError('Effectifs différents du manifeste')
    for df in (zone, period):
        invalid = (~F.col('run_id').eqNullSafe(F.lit(run)) |
                   ~F.col('vigilance_run_id').eqNullSafe(F.lit(VIGILANCE_RUN)) |
                   ~F.col('weather_kpi_run_id').eqNullSafe(F.lit(KPI_RUN)) |
                   ~F.col('snapshot_sha256').eqNullSafe(F.lit(marker[0].snapshot_sha256)) |
                   ~F.col('buffer_radius_km').eqNullSafe(F.lit(marker[0].buffer_radius_km)))
        if df.filter(invalid).limit(1).count():
            raise ValueError('Provenance incohérente')
    kpi = (spark.read.format('delta').option('versionAsOf', 0).load('s3a://gold/kpi_meteo_period')
           .filter(F.col('run_id') == KPI_RUN)
           .select('period_type', 'period_start', 'zone_id',
                   F.col('observed_hours').alias('_observed'), F.col('intense_hours').alias('_intense'),
                   F.col('precip_sum_mm').alias('_rain'), F.col('max_gust_kmh').alias('_gust')))
    checked = zone.join(kpi, ['period_type', 'period_start', 'zone_id'], 'left')
    bad = (~F.col('weather_observed_hours').eqNullSafe(F.col('_observed')) |
           ~F.col('weather_intense_hours').eqNullSafe(F.col('_intense')) |
           ~F.col('weather_precip_sum_mm').eqNullSafe(F.col('_rain')) |
           ~F.col('weather_max_gust_kmh').eqNullSafe(F.col('_gust')))
    if checked.filter(bad).limit(1).count():
        raise ValueError('KPI météo modifiés ou multipliés')
    totals = zone.groupBy('period_type', 'period_start').agg(
        F.sum(F.when(F.col('vigilance_hours') > 0, 1).otherwise(0)).alias('_zones'),
        F.sum('vigilance_hours').alias('_hours'), F.sum('exposed_segments').alias('_zone_exposure_sum'))
    if period.join(totals, ['period_type', 'period_start']).filter(
            (F.col('zones_in_vigilance') != F.col('_zones')) |
            (F.col('zone_vigilance_hours') != F.col('_hours'))).limit(1).count():
        raise ValueError('Totaux et agrégations par zone incohérents')
    bridge = (spark.read.format('delta').option('versionAsOf', marker[0].bridge_delta_version)
              .load('s3a://gold/bridge_zone_road')
              .filter((F.col('snapshot_sha256') == marker[0].snapshot_sha256) &
                      (F.col('buffer_radius_km') == marker[0].buffer_radius_km)))
    counts = bridge.agg(F.count('*').alias('links'), F.countDistinct('road_segment_id').alias('segments')).first()
    if counts.links == counts.segments and period.join(totals, ['period_type', 'period_start']).filter(
            (F.col('exposed_segments_distinct') != F.col('_zone_exposure_sum')) |
            (F.col('road_segments_distinct') != counts.segments)).limit(1).count():
        raise ValueError('Décompte distinct des segments incohérent')
    print('ROAD_BRIDGE_COUNTS', counts.asDict(), flush=True)
    print('ROAD_VERIFIED', marker[0].asDict(), flush=True)
    print('ROAD_SCHEMAS', zone.schema.simpleString(), period.schema.simpleString(), flush=True)
    print('ROAD_MONTHLY', [r.asDict() for r in period.filter(F.col('period_type') == 'month')
          .select('period_start', 'zones_in_vigilance', 'zone_vigilance_hours', 'road_segments_distinct',
                  'exposed_segments_distinct', 'precip_sum_vigilance_zone_mm', 'max_gust_vigilance_kmh')
          .orderBy('period_start').collect()], flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('stage', choices=['publish', 'verify']); p.add_argument('--run-id', required=True)
    p.add_argument('--snapshot-sha256'); p.add_argument('--radius-km', type=float, default=10.)
    p.add_argument('--bridge-version', type=int)
    a = p.parse_args()
    if a.stage == 'publish' and (not a.snapshot_sha256 or a.bridge_version is None):
        p.error('snapshot et version Delta du pont obligatoires')
    s = get_spark('publish_road_vigilance'); s.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        if a.stage == 'publish': publish(s, a.run_id, a.snapshot_sha256, a.radius_km, a.bridge_version)
        else: verify(s, a.run_id)
    finally:
        s.stop()


if __name__ == '__main__': main()
