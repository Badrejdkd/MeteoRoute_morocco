"""Jeu synthétique : un tronçon partagé entre deux zones et deux périodes."""
import pytest
from pyspark.sql import functions as F
from analytics.road_vigilance_kpis import road_vigilance_periods
from analytics.publish_road_vigilance import paths


def inputs(spark):
    vigilance = spark.sql("""SELECT * FROM VALUES
      ('r','A',timestamp'2025-01-01 00:00:00','historical_replay',0.3,'best_match',0.8D,1),
      ('r','B',timestamp'2025-01-01 00:00:00','historical_replay',0.3,'best_match',0.7D,1),
      ('r','A',timestamp'2025-01-02 00:00:00','historical_replay',0.3,'best_match',0.1D,0),
      ('r','B',timestamp'2025-01-02 00:00:00','historical_replay',0.3,'best_match',0.1D,0)
      AS t(run_id,zone_id,decision_time_utc,data_type,decision_threshold,weather_source_model,positive_probability,predicted_class)""")
    weather = spark.sql("""SELECT * FROM VALUES
      ('A',timestamp'2025-01-01 00:00:00','historical','best_match',2.0D,40.0D,'valid'),
      ('B',timestamp'2025-01-01 00:00:00','historical','best_match',3.0D,60.0D,'valid'),
      ('A',timestamp'2025-01-02 00:00:00','historical','best_match',9.0D,80.0D,'valid'),
      ('B',timestamp'2025-01-02 00:00:00','historical','best_match',0.0D,10.0D,'valid')
      AS t(zone_id,valid_time_utc,data_type,source_model,precipitation_mm,wind_gusts_kmh,quality_status)""")
    bridge = spark.sql("""SELECT * FROM VALUES
      ('A','shared','s',10.0D,'valid'), ('B','shared','s',10.0D,'valid'),
      ('A','a-only','s',10.0D,'valid'), ('B','other-snapshot','other',10.0D,'valid')
      AS t(zone_id,road_segment_id,snapshot_sha256,buffer_radius_km,quality_status)""")
    return vigilance, weather, bridge


def test_zone_aggregation_and_shared_segment(spark):
    v, w, b = inputs(spark)
    zone, total = road_vigilance_periods(v, w, b, run_id='r', snapshot_sha256='s', radius_km=10)
    z = {r.zone_id: r.asDict() for r in zone.filter("period_type='day' AND period_start=date'2025-01-01'").collect()}
    assert z['A']['road_segments_in_buffer'] == 2 and z['B']['road_segments_in_buffer'] == 1
    assert z['A']['precip_sum_vigilance_mm'] == 2.0
    rows = {str(r.period_start): r.asDict() for r in total.filter("period_type='day'").collect()}
    assert rows['2025-01-01']['zones_in_vigilance'] == 2
    assert rows['2025-01-01']['exposed_segments_distinct'] == 2
    assert rows['2025-01-01']['precip_sum_vigilance_zone_mm'] == 5.0
    assert rows['2025-01-01']['max_gust_vigilance_kmh'] == 60.0
    assert rows['2025-01-02']['exposed_segments_distinct'] == 0


def test_invalid_provenance_and_duplicate_bridge_rejected(spark):
    v, w, b = inputs(spark)
    with pytest.raises(ValueError, match='vide ou absent'):
        road_vigilance_periods(v, w, b, run_id='missing', snapshot_sha256='s', radius_km=10)
    with pytest.raises(ValueError, match='dupliquée'):
        road_vigilance_periods(v, w, b.unionByName(b), run_id='r', snapshot_sha256='s', radius_km=10)


def test_missing_weather_is_not_zero_and_monthly_has_no_double_count(spark):
    v, w, b = inputs(spark)
    w = w.withColumn('precipitation_mm', F.when(F.col('zone_id') == 'A', F.lit(None).cast('double'))
                     .otherwise(F.col('precipitation_mm')))
    zone, total = road_vigilance_periods(v, w, b, run_id='r', snapshot_sha256='s', radius_km=10)
    a = zone.filter("zone_id='A' AND period_type='month'").first()
    assert a.precip_sum_vigilance_mm is None and a.valid_precip_vigilance_hours == 0
    month = total.filter("period_type='month'").first()
    assert month.exposed_segments_distinct == 2 and month.precip_sum_vigilance_zone_mm == 3.0


def test_publication_paths_are_isolated():
    zone, period, marker = paths('r3road_20261207_01')
    assert len({zone, period, marker}) == 3 and marker.endswith('/manifest')
    for unsafe in ('../gold/fact', 'a/b', '', 'short'):
        with pytest.raises(ValueError):
            paths(unsafe)
