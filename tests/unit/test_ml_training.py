"""Tests synthétiques R3.4 : aucun accès Delta/MinIO, modèles légers."""
import json
import pytest
pytest.importorskip("pyspark")
from pyspark.sql import functions as F
from machine_learning.features.build_features import NUMERIC_FEATURES, CATEGORICAL_FEATURES
from machine_learning.training.build_pipeline import build_pipeline
from machine_learning.training.train_models import prepare_train_validation, train_and_compare, select_model, validation_metrics


@pytest.fixture(scope="module")
def sample(spark):
    df = spark.range(24).withColumn("split", F.when(F.col("id") < 18, "train")
                                    .when(F.col("id") < 22, "validation").otherwise("test"))
    t = (F.when(F.col("split") == "train", F.lit("2023-02-01 00:00:00").cast("timestamp"))
         .when(F.col("split") == "validation", F.lit("2024-02-01 00:00:00").cast("timestamp"))
         .otherwise(F.lit("2025-02-01 00:00:00").cast("timestamp")))
    df = (df.withColumn("valid_time_utc", t + F.expr("id * INTERVAL 1 HOUR"))
          .withColumn("label_horizon_end_utc", F.col("valid_time_utc") + F.expr("INTERVAL 3 HOURS"))
          .withColumn("zone_id", F.when(F.col("split") == "train", F.when(F.col("id") % 2 == 0, "CAS").otherwise("FES")).otherwise("UNKNOWN"))
          .withColumn("season", F.when(F.col("split") == "train", "winter").otherwise("unknown_season"))
          .withColumn("data_type", F.lit("historical")).withColumn("source_model", F.lit("best_match"))
          .withColumn("precip_threshold_mm", F.lit(10.0)).withColumn("gust_threshold_kmh", F.lit(60.0))
          .withColumn("training_eligible", F.lit(True))
          .withColumn("label", F.when(F.col("split") == "test", F.lit(9.0)).otherwise((F.col("id") % 2).cast("double")))
          .withColumn("future_complete_hours", F.lit(9999)))
    for i, name in enumerate(NUMERIC_FEATURES):
        value = F.when(F.col("split") != "train", F.lit(10000.0)).otherwise(
            (F.col("id") % 2).cast("double") * 2 + (F.col("id") % 5).cast("double") / 10 + F.lit(i / 1000))
        if name == "temperature_c":
            value = F.when(F.col("id") == 0, F.lit(None).cast("double")).otherwise(value)
        df = df.withColumn(name, value)
    return df.withColumn('hour_utc', F.col('hour_utc').cast('int'))


def test_pipeline_feature_whitelist_and_configuration(spark):
    for algorithm in ("logistic_regression", "random_forest", "gbt"):
        stages = build_pipeline(algorithm, quick=True).getStages()
        assert stages[0].getInputCols() == NUMERIC_FEATURES
        assert stages[1].getInputCols() == CATEGORICAL_FEATURES
        assert set(stages[3].getInputCols()) == {f'_imputed_{x}' for x in NUMERIC_FEATURES} | {f'_encoded_{x}' for x in CATEGORICAL_FEATURES}
        assert 'future_complete_hours' not in stages[3].getInputCols()
        assert len(stages) == (6 if algorithm == 'logistic_regression' else 5)
    with pytest.raises(ValueError):
        build_pipeline('unknown')


def test_reject_invalid_and_ignore_test(sample):
    train, validation, counts = prepare_train_validation(sample)
    assert counts == {'train': {0: 9, 1: 9}, 'validation': {0: 2, 1: 2}}
    assert train.schema['hour_utc'].dataType.simpleString() == 'double'
    assert set(train.columns) == set(validation.columns) == set(NUMERIC_FEATURES + CATEGORICAL_FEATURES + ['label'])
    with pytest.raises(ValueError, match='deux classes'):
        prepare_train_validation(sample.filter((F.col('split') != 'train') | (F.col('label') == 1)))
    with pytest.raises(ValueError, match='frontière'):
        prepare_train_validation(sample.withColumn('split', F.when(F.col('id') == 0, 'validation').otherwise(F.col('split'))))
    with pytest.raises(ValueError, match='Colonnes absentes'):
        prepare_train_validation(sample.drop('gust_threshold_kmh'))


def test_train_three_models_unknown_categories_and_train_only(sample):
    result = train_and_compare(sample, quick=True, seed=42)
    json.dumps(result['reports'], allow_nan=False)
    assert set(result['models']) == {'logistic_regression', 'random_forest', 'gbt'}
    _, validation, _ = prepare_train_validation(sample)
    for name, model in result['models'].items():
        report = result['reports'][name]
        print(f"fit synthétique {name}: {report['training_seconds']:.2f} s")
        assert report['training_seconds'] >= 0
        assert report['class_counts'] == {'train': {0: 9, 1: 9}, 'validation': {0: 2, 1: 2}}
        assert report['validation_metrics']['pr_auc'] is not None
        prediction = model.transform(validation).select('prediction', 'rawPrediction', 'probability').first()
        assert prediction.prediction in (0.0, 1.0) and len(prediction.probability) == 2
        indexer = model.stages[1]
        assert 'UNKNOWN' not in indexer.labelsArray[0] and 'unknown_season' not in indexer.labelsArray[1]
        mean = model.stages[0].surrogateDF.select('temperature_c').first()[0]
        assert mean < 10  # validation/test à 10000, absents de l'ajustement
        if name == 'logistic_regression':
            assert max(model.stages[4].std.toArray()) < 100  # standardisation sur train
    assert result['selected_by_validation_pr_auc'] in result['models']
    assert select_model({'a': {'validation_metrics': {'pr_auc': 0.7}, 'test_metric': 0.0},
                         'b': {'validation_metrics': {'pr_auc': 0.6}, 'test_metric': 1.0}}) == 'a'
    assert select_model({'a': {'validation_metrics': {'pr_auc': None}}}) is None
    assert select_model({'a': {'validation_metrics': {'pr_auc': float('nan')}}}) is None


def test_undefined_validation_metrics(spark):
    predictions = spark.sql("SELECT CAST(0 AS DOUBLE) label, CAST(0 AS DOUBLE) prediction")
    assert validation_metrics(predictions, {0: 1, 1: 0}) == {
        'pr_auc': None, 'precision': None, 'recall': None, 'f1': None}
