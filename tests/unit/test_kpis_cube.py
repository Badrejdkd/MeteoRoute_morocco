"""KPI et cube R3.2 : données synthétiques, Spark local sans Delta/MinIO."""
import pytest
from datetime import datetime, timezone

pytest.importorskip("pyspark")
from pyspark.sql import functions as F
from analytics.build_kpis import prepare_historical, build_kpis, build_road_exposure, check_threshold, select_forecast_as_of
from analytics.cube_spark_sql import build_cube


@pytest.fixture(scope="module")
def fact(spark):
    # Requête SQL pour fixer les instants en UTC indépendamment du fuseau Windows.
    return spark.sql("""
        SELECT zone_id, CAST(ts AS TIMESTAMP) valid_time_utc,
               to_date(CAST(ts AS TIMESTAMP)) date_key, data_type, source_model,
               CAST(precip AS DOUBLE) precipitation_mm, CAST(gust AS DOUBLE) wind_gusts_kmh,
               quality_status
        FROM VALUES
          ('CAS','2024-02-29 22:00:00','historical','best_match',10.0,20.0,'valid'),
          ('CAS','2024-02-29 23:00:00','historical','best_match',11.0,30.0,'valid'),
          ('CAS','2024-03-01 00:00:00','historical','best_match',10.0,12.0,'valid'),
          ('FES','2024-02-29 22:00:00','historical','best_match',NULL,5.0,'valid'),
          ('FES','2024-02-29 23:00:00','historical','best_match',15.0,40.0,'valid'),
          ('CAS','2024-02-29 22:00:00','forecast','best_match',99.0,99.0,'valid'),
          ('CAS','2024-02-29 22:00:00','forecast','best_match',99.0,99.0,'valid'),
          ('CAS','2024-02-29 22:00:00','historical','other_model',99.0,99.0,'valid')
        AS t(zone_id, ts, data_type, source_model, precip, gust, quality_status)
    """)


@pytest.fixture(scope="module")
def prepared(fact):
    return prepare_historical(fact)


def test_kpis_daily_monthly_and_utc(prepared):
    rows = {(r.period_type, str(r.period_start), r.zone_id): r for r in build_kpis(prepared).collect()}
    cas = rows[("day", "2024-02-29", "CAS")]
    assert (cas.observed_hours, cas.intense_hours, cas.intense_episodes_started) == (2, 2, 1)
    assert (cas.precip_sum_mm, cas.max_gust_kmh, cas.expected_hours, cas.concerned_zones) == (21.0, 30.0, 24, 1)
    assert cas.intense_frequency == 1.0 and cas.observation_coverage == pytest.approx(2 / 24)
    assert cas.episodes_per_24_valid_hours == 12.0
    fes = rows[("day", "2024-02-29", "FES")]
    assert (fes.observed_hours, fes.valid_precip_hours, fes.intense_hours) == (2, 1, 1)
    assert fes.precip_sum_mm == 15.0 and fes.precip_coverage == pytest.approx(1 / 24)
    feb = rows[("month", "2024-02-01", "CAS")]
    assert feb.expected_hours == 29 * 24 and feb.precip_sum_mm == 21.0
    march = rows[("day", "2024-03-01", "CAS")]
    assert march.intense_hours == 1 and march.intense_episodes_started == 0


def test_cube_totals_and_subtotals(prepared):
    rows = {(r.grouping_id, str(r.period_start), r.zone_id, r.intensity_class): r for r in build_cube(prepared).collect()}
    total = rows[(7, 'None', None, None)]
    assert (total.observed_hours, total.intense_hours, total.precip_sum_mm, total.concerned_zones) == (5, 4, 46.0, 2)
    feb = rows[(3, '2024-02-01', None, None)]
    assert (feb.observed_hours, feb.intense_hours, feb.precip_sum_mm, feb.concerned_zones) == (4, 3, 36.0, 2)
    unknown = rows[(0, '2024-02-01', 'FES', 'unknown')]
    assert unknown.observed_hours == 1 and unknown.valid_precip_hours == 0 and unknown.precip_sum_mm is None


def test_road_exposure_distinct_segment_across_zones(spark, prepared):
    bridge = spark.sql("""SELECT * FROM VALUES
      ('CAS','r1','snap',10.0,'valid'), ('FES','r1','snap',10.0,'valid'),
      ('FES','r2','snap',10.0,'valid'), ('FES','r3','other',10.0,'valid'), ('FES','r4','snap',5.0,'valid')
      AS t(zone_id, road_segment_id, snapshot_sha256, buffer_radius_km, quality_status)""")
    rows = {(r.period_type, str(r.period_start)): r for r in build_road_exposure(prepared, bridge, 'snap', 10.0).collect()}
    feb = rows[("day", "2024-02-29")]
    assert (feb.exposed_segment_count, feb.linked_concerned_zones) == (2, 2)
    assert feb.snapshot_sha256 == 'snap' and feb.buffer_radius_km == 10.0
    with pytest.raises(ValueError, match='dupliquée'):
        build_road_exposure(prepared, bridge.unionByName(bridge), 'snap', 10.0)


def test_empty_and_duplicate_historical(fact):
    with pytest.raises(ValueError, match='dupliquée'):
        prepare_historical(fact.unionByName(fact.filter((F.col('data_type') == 'historical') & (F.col('zone_id') == 'FES'))))
    empty = prepare_historical(fact.filter(F.lit(False)))
    assert build_kpis(empty).count() == 0
    assert build_cube(empty).count() == 0
    with pytest.raises(ValueError):
        check_threshold(float('nan'))


def test_forecast_revision_as_of(spark):
    forecast = spark.sql("""SELECT zone_id, CAST(valid AS TIMESTAMP) valid_time_utc,
       data_type, source_model, CAST(fetched AS TIMESTAMP) fetched_at_utc, observation_type, temporal_type
       FROM VALUES
       ('CAS','2024-03-01 12:00:00','forecast','best_match','2024-03-01 08:00:00','hourly','future_forecast'),
       ('CAS','2024-03-01 12:00:00','forecast','best_match','2024-03-01 09:00:00','hourly','future_forecast'),
       ('CAS','2024-03-01 12:00:00','forecast','best_match','2024-03-01 11:00:00','hourly','future_forecast')
       AS t(zone_id, valid, data_type, source_model, fetched, observation_type, temporal_type)""")
    selected = (select_forecast_as_of(forecast, datetime(2024, 3, 1, 10, tzinfo=timezone.utc))
                .select(F.date_format('fetched_at_utc', 'yyyy-MM-dd HH:mm').alias('fetched')).collect())
    assert len(selected) == 1
    assert selected[0].fetched == '2024-03-01 09:00'
    with pytest.raises(ValueError, match='dupliquée'):
        select_forecast_as_of(forecast.unionByName(forecast), datetime(2024, 3, 1, 10, tzinfo=timezone.utc))
    with pytest.raises(ValueError, match='fuseau'):
        select_forecast_as_of(forecast, datetime(2024, 3, 1, 10))


def test_missing_measures_and_configurable_threshold(fact):
    missing = fact.filter((F.col('zone_id') == 'FES') & F.col('precipitation_mm').isNull())
    row = build_kpis(prepare_historical(missing)).filter(F.col('period_type') == 'day').first()
    assert row.precip_sum_mm is None and row.intense_frequency is None
    assert row.valid_precip_hours == 0 and row.precip_coverage == 0.0
    higher = build_kpis(prepare_historical(fact, threshold_mm=20.0))
    row = higher.filter((F.col('zone_id') == 'CAS') & (F.col('period_type') == 'month') &
                        (F.col('period_start') == F.lit('2024-02-01'))).first()
    assert row.intense_hours == 0 and row.threshold_mm_per_hour == 20.0
