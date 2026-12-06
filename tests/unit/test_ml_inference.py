"""Tests de replay synthétique, sans Delta ni service externe."""
from datetime import datetime, timezone
from unittest.mock import patch
import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F
from machine_learning.evaluation.evaluate import FrozenSelection
from machine_learning.training.build_pipeline import build_pipeline
from machine_learning.training.train_models import prepare_train_validation
from machine_learning.inference import build_fact_vigilance as job
from tests.unit.test_ml_training import sample


@pytest.fixture(scope="module")
def selection(sample):
    train, _, _ = prepare_train_validation(sample)
    model = build_pipeline('logistic_regression', quick=True, seed=42).fit(train)
    return FrozenSelection('logistic_regression', model, .8, 'best_match', 10., 60., 'training:v1')


@pytest.fixture(scope="module")
def weather(spark):
    return (spark.range(10).withColumn('zone_id', F.lit('CAS'))
       .withColumn('valid_time_utc', F.to_timestamp(F.lit('2023-02-01')) + F.expr('id * INTERVAL 1 HOUR'))
       .withColumn('fetched_at_utc', F.to_timestamp(F.lit('2026-01-01')))
       .withColumn('data_type', F.lit('historical')).withColumn('source_model', F.lit('best_match'))
       .withColumn('quality_status', F.lit('valid')).withColumn('temperature_c', F.lit(12.))
       .withColumn('relative_humidity_pct', F.lit(50.)).withColumn('precipitation_mm', F.lit(1.))
       .withColumn('wind_speed_kmh', F.lit(10.)).withColumn('wind_gusts_kmh', F.lit(20.)))


def infer(df, selection, **kwargs):
    options = dict(run_id='run-1', model_id='model-1', model_version='v1', dataset_version='data:v1',
                   published_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc))
    options.update(kwargs)
    return job.build_fact_vigilance(df, selection, **options)


def test_replay_contract_and_no_training(weather, selection):
    with patch('pyspark.ml.Pipeline.fit', side_effect=AssertionError('fit interdit')):
        fact, counts = infer(weather, selection)
        rows = fact.orderBy('decision_time_utc').collect()
    assert counts == {'input_rows': 10, 'excluded_incomplete': 6, 'predicted_rows': 4}
    assert len(rows) == 4
    row = rows[0]
    assert row.data_type == 'historical_replay' and row.weather_issued_at_utc is None
    assert row.horizon_start_utc - row.decision_time_utc == __import__('datetime').timedelta(hours=1)
    assert row.horizon_end_utc - row.decision_time_utc == __import__('datetime').timedelta(hours=3)
    assert 0 <= row.positive_probability <= 1
    assert row.predicted_class == int(row.positive_probability >= .8)
    assert row.dataset_version == 'data:v1' and row.training_dataset_provenance == 'training:v1'
    assert row.model_id == 'model-1' and row.run_id == 'run-1'
    assert job.FACT_KEY == ['run_id', 'zone_id', 'decision_time_utc']


def test_future_does_not_change_prior_prediction_and_forecast_ignored(weather, selection):
    base, _ = infer(weather, selection)
    changed = weather.withColumn('precipitation_mm', F.when(F.col('id') >= 7, F.lit(200.)).otherwise(F.col('precipitation_mm')))
    forecast = weather.filter('id = 6').withColumn('data_type', F.lit('forecast')).withColumn('precipitation_mm', F.lit(999.))
    modified, _ = infer(changed.unionByName(forecast), selection)
    a = base.orderBy('decision_time_utc').first()
    b = modified.orderBy('decision_time_utc').first()
    assert a.decision_time_utc == b.decision_time_utc
    assert a.positive_probability == pytest.approx(b.positive_probability)


def test_refuse_invalid_and_incomplete(weather, selection):
    with pytest.raises(ValueError, match='désactivée'):
        infer(weather, selection, mode='updated')
    with pytest.raises(ValueError, match='PipelineModel'):
        infer(weather, None)
    with pytest.raises(ValueError, match='dupliquée'):
        infer(weather.unionByName(weather.filter('id = 0')), selection)
    with pytest.raises(ValueError, match='complètes'):
        infer(weather.limit(6), selection)
    with pytest.raises(ValueError, match='UTC'):
        infer(weather, selection, published_at_utc=datetime(2026, 1, 1))
    with pytest.raises(ValueError, match='absentes'):
        infer(weather.drop('fetched_at_utc'), selection)
    selection.model.stages[3].setInputCols(['temperature_c'])
    try:
        with pytest.raises(ValueError, match='incompatible'):
            job.validate_model(selection)
    finally:
        job_selection_columns = [f'_imputed_{n}' for n in job.NUMERIC_FEATURES] + [f'_encoded_{n}' for n in job.CATEGORICAL_FEATURES]
        selection.model.stages[3].setInputCols(job_selection_columns)


def test_null_weather_excludes_affected_window(weather, selection):
    changed = weather.withColumn('temperature_c', F.when(F.col('id') == 0, F.lit(None).cast('double'))
                                 .otherwise(F.col('temperature_c')))
    fact, counts = infer(changed, selection)
    assert counts['excluded_incomplete'] == 7
    assert fact.count() == 3


def test_publish_paths_and_keys(weather, selection):
    fact, _ = infer(weather, selection)
    with pytest.raises(ValueError, match='différer'):
        job.publish_run(fact, 'same', 'same')
    with pytest.raises(ValueError, match='dupliquée'):
        job.publish_run(fact.unionByName(fact), 'fact', 'manifest')


def test_publish_uses_marker_after_verification(weather, selection, monkeypatch):
    fact, _ = infer(weather, selection)
    calls = []
    monkeypatch.setattr(job, 'table_exists', lambda spark, path, fmt: False)
    # Doublure pour la lecture après MERGE : pas d'écriture Delta réelle.
    reader_type = type(fact.sparkSession.read)
    with patch.object(reader_type, 'format', return_value=fact.sparkSession.read), \
         patch.object(reader_type, 'load', return_value=fact):
        monkeypatch.setattr(job, 'merge_delta', lambda df, path, condition: calls.append((path, condition)))
        job.publish_run(fact, 'fact-path', 'manifest-path')
    assert [entry[0] for entry in calls] == ['fact-path', 'manifest-path']


def test_publish_retry_and_read_only_complete_run(spark, monkeypatch):
    fact = spark.sql("""SELECT 'r1' run_id, 'CAS' zone_id, timestamp'2023-01-01 06:00:00' decision_time_utc,
        'm1' model_id, 'v1' model_version, 'logistic_regression' algorithm, 'data:v1' dataset_version,
        'train:v1' training_dataset_provenance, 'best_match' weather_source_model,
        'historical_replay' data_type, CAST(0.8 AS DOUBLE) decision_threshold,
        CAST(10.0 AS DOUBLE) precip_threshold_mm, CAST(60.0 AS DOUBLE) gust_threshold_kmh,
        timestamp'2026-01-01 00:00:00' published_at_utc""")
    tables, calls = {}, []
    monkeypatch.setattr(job, 'table_exists', lambda spark, path, fmt: path in tables)
    def merge(df, path, condition):
        calls.append(path)
        tables[path] = df
    monkeypatch.setattr(job, 'merge_delta', merge)
    reader = spark.read
    reader_type = type(reader)
    with patch.object(reader_type, 'format', return_value=reader), \
         patch.object(reader_type, 'load', side_effect=lambda path: tables[path]):
        job.publish_run(fact, 'fact', 'manifest')
        job.publish_run(fact, 'fact', 'manifest')
        assert calls == ['fact', 'manifest']
        assert job.read_complete_run(spark, 'fact', 'manifest', 'r1').count() == 1
        with pytest.raises(ValueError, match='autre contenu'):
            job.publish_run(fact.withColumn('model_version', F.lit('v2')), 'fact', 'manifest')
        with pytest.raises(ValueError, match='absent'):
            job.read_complete_run(spark, 'fact', 'manifest', 'missing')
