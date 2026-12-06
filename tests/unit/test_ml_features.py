"""Tests Spark R3.3 avec des données synthétiques sans Delta ou MinIO."""
from datetime import datetime

import pytest
pytest.importorskip("pyspark")
from pyspark.sql import functions as F
from machine_learning.features.build_labels import prepare_history, build_labels, label_summary, profile_training_gusts
from machine_learning.features.build_features import build_features, build_dataset, NUMERIC_FEATURES, CATEGORICAL_FEATURES
from machine_learning.training.split_temporal import assign_temporal_split, split_summary


@pytest.fixture(scope="module")
def source(spark):
    return spark.sql("""
      SELECT zone_id, CAST(ts AS TIMESTAMP) valid_time_utc, data_type, 'best_match' source_model,
             CAST(temp AS DOUBLE) temperature_c, CAST(60 AS DOUBLE) relative_humidity_pct,
             CAST(precip AS DOUBLE) precipitation_mm, CAST(10 AS DOUBLE) wind_speed_kmh,
             CAST(gust AS DOUBLE) wind_gusts_kmh, quality_status
      FROM VALUES
      ('CAS','2023-01-01 00:00:00','historical',10,0,10,'valid'),
      ('CAS','2023-01-01 01:00:00','historical',11,0,10,'valid'),
      ('CAS','2023-01-01 02:00:00','historical',12,12,10,'valid'),
      ('CAS','2023-01-01 03:00:00','historical',13,0,10,'valid'),
      ('CAS','2023-01-01 04:00:00','historical',14,0,10,'valid'),
      ('CAS','2023-01-01 05:00:00','historical',15,NULL,10,'valid'),
      ('CAS','2023-01-01 06:00:00','historical',16,0,10,'valid'),
      ('CAS','2023-01-01 07:00:00','historical',17,0,10,'valid'),
      ('CAS','2023-01-01 08:00:00','historical',18,NULL,70,'valid'),
      ('CAS','2023-01-01 10:00:00','historical',20,0,10,'invalid'),
      ('CAS','2023-01-01 09:00:00','forecast',19,100,100,'valid'),
      ('FES','2023-01-01 00:00:00','historical',100,0,10,'valid'),
      ('FES','2023-01-01 01:00:00','historical',101,0,10,'valid'),
      ('FES','2023-01-01 02:00:00','historical',102,0,10,'valid'),
      ('FES','2023-01-01 03:00:00','historical',103,0,10,'valid')
      AS t(zone_id,ts,data_type,temp,precip,gust,quality_status)
    """)


def keyed(df, fields):
    rows = df.select("zone_id", F.date_format("valid_time_utc", "yyyy-MM-dd HH:mm").alias("time"), *fields).collect()
    return {(r.zone_id, r.time): r for r in rows}


def test_labels_positive_negative_unknown_and_zones(source):
    labels = build_labels(prepare_history(source), 60.0)
    rows = keyed(labels, ["label", "future_complete_hours"])
    assert rows['CAS', '2023-01-01 00:00'].label == 1
    assert rows['CAS', '2023-01-01 03:00'].label is None  # null à 05 h
    assert rows['CAS', '2023-01-01 07:00'].label == 1  # 08 h confirmé, 09 h absente
    assert rows['CAS', '2023-01-01 08:00'].label is None  # observation invalide à 10 h
    assert rows['FES', '2023-01-01 00:00'].label == 0
    assert rows['FES', '2023-01-01 01:00'].label is None
    summary = label_summary(labels).first()
    assert summary.total == 14 and summary.positive + summary.negative + summary.unknown == 14
    assert summary.positive_rate + summary.negative_rate + summary.unknown_rate == pytest.approx(1.0)
    assert ('CAS', '2023-01-01 09:00') not in rows


def hourly_grid(spark):
    return spark.sql("""SELECT CASE WHEN id < 9 THEN 'CAS' ELSE 'FES' END zone_id,
       timestamp'2023-01-01 00:00:00' + (id % 9) * interval 1 hour valid_time_utc,
       'historical' data_type, 'best_match' source_model,
       CAST(10 + (id % 9) + CASE WHEN id < 9 THEN 0 ELSE 100 END AS DOUBLE) temperature_c,
       CAST(60 AS DOUBLE) relative_humidity_pct, CAST(id % 9 AS DOUBLE) precipitation_mm,
       CAST(10 AS DOUBLE) wind_speed_kmh, CAST(10 + (id % 9) AS DOUBLE) wind_gusts_kmh,
       'valid' quality_status FROM range(18)""")


def test_lags_rolling_windows_and_no_future_leakage(spark):
    source = hourly_grid(spark)
    base = build_features(prepare_history(source))
    shifted = source.withColumn("temperature_c", F.when(F.hour("valid_time_utc") > 6, 9999.0).otherwise(F.col("temperature_c")))
    changed = build_features(prepare_history(shifted))
    cols = ["temperature_c", "temperature_c_lag_1h", "temperature_c_lag_3h", "temperature_c_lag_6h",
            "precipitation_sum_past_6h", "temperature_avg_past_6h", "gust_max_past_6h", "feature_missing_count"]
    a = keyed(base.filter(F.hour("valid_time_utc") == 6), cols)
    b = keyed(changed.filter(F.hour("valid_time_utc") == 6), cols)
    cas = a['CAS', '2023-01-01 06:00']
    assert (cas.temperature_c, cas.temperature_c_lag_1h, cas.temperature_c_lag_3h, cas.temperature_c_lag_6h) == (16, 15, 13, 10)
    assert (cas.precipitation_sum_past_6h, cas.temperature_avg_past_6h, cas.gust_max_past_6h) == (15, 12.5, 15)
    assert cas.feature_missing_count == 0 and tuple(cas)[2:] == tuple(b['CAS', '2023-01-01 06:00'])[2:]
    assert a['FES', '2023-01-01 06:00'].temperature_c_lag_6h == 110
    assert 'label' not in NUMERIC_FEATURES + CATEGORICAL_FEATURES


def test_missing_hour_is_not_a_row_lag(spark):
    missing = hourly_grid(spark).filter(~((F.col("zone_id") == "CAS") & (F.hour("valid_time_utc") == 3)))
    row = keyed(build_features(prepare_history(missing)).filter((F.col("zone_id") == "CAS") & (F.hour("valid_time_utc") == 6)),
                ["temperature_c_lag_3h", "temperature_c_lag_6h", "precipitation_sum_past_6h", "feature_missing_count"])
    row = row['CAS', '2023-01-01 06:00']
    assert row.temperature_c_lag_3h is None and row.temperature_c_lag_6h == 10
    assert row.precipitation_sum_past_6h is None and row.feature_missing_count > 0


def test_split_boundaries_embargo_and_preserved_context(spark):
    times = spark.sql("""SELECT CAST(ts AS TIMESTAMP) valid_time_utc FROM VALUES
      ('2020-12-31 23:00:00'), ('2023-12-31 20:00:00'), ('2023-12-31 21:00:00'),
      ('2024-01-01 00:00:00'), ('2024-12-31 20:00:00'), ('2024-12-31 21:00:00'),
      ('2025-01-01 00:00:00'), ('2025-12-31 20:00:00'), ('2025-12-31 21:00:00'),
      ('2026-01-01 00:00:00') AS t(ts)""")
    rows = {r.time: r.split for r in assign_temporal_split(times).select(F.date_format('valid_time_utc','yyyy-MM-dd HH:mm').alias('time'), 'split').collect()}
    assert list(rows.values()).count('embargo') == 3
    assert rows['2023-12-31 20:00'] == 'train' and rows['2023-12-31 21:00'] == 'embargo'
    assert rows['2024-01-01 00:00'] == 'validation' and rows['2024-12-31 20:00'] == 'validation'
    assert rows['2025-01-01 00:00'] == 'test' and rows['2025-12-31 20:00'] == 'test'
    assert rows['2020-12-31 23:00'] == 'out_of_scope' and rows['2026-01-01 00:00'] == 'out_of_scope'
    history = hourly_grid(spark).filter(F.col('zone_id') == 'CAS').withColumn('valid_time_utc', F.col('valid_time_utc') - F.expr('INTERVAL 6 HOURS') + F.expr('INTERVAL 1 YEAR'))
    row = assign_temporal_split(build_features(prepare_history(history))).filter(F.col('valid_time_utc') == F.lit('2024-01-01 00:00:00').cast('timestamp')).first()
    assert row.split == 'validation' and row.temperature_c_lag_6h == 10


def test_dataset_eligibility_empty_and_quality(source, spark):
    df = build_dataset(source, gust_threshold_kmh=60.0)
    rows = keyed(df, ['label', 'training_eligible', 'feature_missing_count'])
    assert not rows['CAS', '2023-01-01 10:00'].training_eligible
    assert rows['FES', '2023-01-01 00:00'].label == 0 and not rows['FES', '2023-01-01 00:00'].training_eligible
    summary = {r.split: r for r in split_summary(df).collect()}
    assert summary['validation'].total == 0 and summary['validation'].eligible_positive_rate is None
    assert (summary['train'].positive_rate_total + summary['train'].negative_rate_total +
            summary['train'].unknown_rate_total) == pytest.approx(1.0)
    empty = build_dataset(source.filter(F.lit(False)), 60.0)
    assert empty.count() == 0 and label_summary(empty).first().total == 0
    with pytest.raises(ValueError):
        build_labels(prepare_history(source), None)
    with pytest.raises(ValueError, match='dupliquée'):
        prepare_history(source.unionByName(source))
    future = (source.withColumn('valid_time_utc', F.col('valid_time_utc') + F.expr('INTERVAL 1 YEAR'))
              .withColumn('wind_gusts_kmh', F.lit(9999.0)))
    profile = profile_training_gusts(prepare_history(source.unionByName(future))).first()
    assert profile.valid_gust_hours == 13 and profile.max_kmh == 70.0
    eligible = build_dataset(hourly_grid(spark), 15.0)
    row = eligible.filter((F.col('zone_id') == 'CAS') & (F.hour('valid_time_utc') == 6)).first()
    assert row.label == 1 and row.training_eligible and row.split == 'train'
