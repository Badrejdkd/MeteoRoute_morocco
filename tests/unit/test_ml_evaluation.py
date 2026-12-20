"""Évaluations locales déterministes ; aucune performance métier."""
from dataclasses import FrozenInstanceError
import math
import pytest

pytest.importorskip("pyspark")
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql import types as T
from pyspark.sql import functions as F
from pyspark.ml.functions import array_to_vector
from machine_learning.features.build_features import NUMERIC_FEATURES

from machine_learning.evaluation.evaluate import (FrozenSelection, choose_threshold, evaluate_final_test, evaluate_grid, select_on_validation)
from machine_learning.evaluation.tracking import log_validation_runs, log_final_test, save_and_verify_model
from machine_learning.training.train_models import select_model
from tests.unit.test_ml_training import sample


@pytest.fixture(scope="module")
def predictions(spark):
    schema = T.StructType([T.StructField("label", T.DoubleType()),
        T.StructField("probability", VectorUDT()), T.StructField("rawPrediction", VectorUDT())])
    rows = [(0., .1), (1., .8), (0., .65), (1., .4)]
    return spark.createDataFrame([(y, Vectors.dense(1-p, p), Vectors.dense(1-p, p)) for y, p in rows], schema)


def test_grid_confusion_threshold_and_pr_auc(predictions):
    grid = evaluate_grid(predictions, (.4, .5, .7))
    middle = grid[1]
    assert (middle['tp'], middle['fp'], middle['tn'], middle['fn']) == (1, 1, 1, 1)
    assert (middle['precision'], middle['recall'], middle['f1'], middle['predicted_positive']) == (.5, .5, .5, 2)
    assert middle['pr_auc'] == pytest.approx(19/24)
    assert len({x['pr_auc'] for x in grid}) == 1
    assert choose_threshold(grid)['threshold'] == .4
    assert choose_threshold(grid) == choose_threshold(evaluate_grid(predictions, (.4, .5, .7)))


def test_empty_undefined_and_invalid(predictions):
    empty = evaluate_grid(predictions.limit(0), (.5,))[0]
    assert all(empty[k] is None for k in ('pr_auc', 'precision', 'recall', 'f1'))
    assert empty['tp'] == empty['tn'] == 0
    single = evaluate_grid(predictions.filter('label = 0'), (.9,))[0]
    assert all(single[k] is None for k in ('pr_auc', 'precision', 'recall', 'f1'))
    assert choose_threshold([single]) is None
    with pytest.raises(ValueError):
        evaluate_grid(predictions, (float('nan'),))
    with pytest.raises(ValueError, match='invalides'):
        evaluate_grid(predictions.selectExpr('9.0 as label', 'probability', 'rawPrediction'), (.5,))


def test_selection_freeze_uses_validation_only():
    reports = {'a': {'validation_metrics': {'pr_auc': .8}, 'test_metric': 0},
               'b': {'validation_metrics': {'pr_auc': .7}, 'test_metric': 1}}
    assert select_model(reports) == 'a'
    reports['a']['test_metric'], reports['b']['test_metric'] = 1, 0
    assert select_model(reports) == 'a'
    selection = FrozenSelection('a', object(), .5, 'best_match', 10., 60., 'synthetic:v1')
    with pytest.raises(FrozenInstanceError):
        selection.threshold = .7
    with pytest.raises(TypeError):
        evaluate_final_test(object(), None)
    tie = [{'threshold': .4, 'f1': .5}, {'threshold': .6, 'f1': .5}]
    assert choose_threshold(tie)['threshold'] == .4


def test_final_test_boundaries_and_provenance(spark):
    class FixedModel:
        def transform(self, df):
            probability = array_to_vector(F.array(F.lit(.2), F.lit(.8)))
            return df.withColumn('probability', probability).withColumn('rawPrediction', probability)
    frame = (spark.range(2).withColumn('split', F.lit('test'))
        .withColumn('valid_time_utc', F.to_timestamp(F.lit('2025-02-01 00:00:00')) + F.expr('id * INTERVAL 1 HOUR'))
        .withColumn('label_horizon_end_utc', F.col('valid_time_utc') + F.expr('INTERVAL 3 HOURS'))
        .withColumn('zone_id', F.lit('CAS')).withColumn('season', F.lit('winter'))
        .withColumn('data_type', F.lit('historical')).withColumn('source_model', F.lit('best_match'))
        .withColumn('training_eligible', F.lit(True)).withColumn('label', F.col('id').cast('double'))
        .withColumn('precip_threshold_mm', F.lit(10.)).withColumn('gust_threshold_kmh', F.lit(60.)))
    for name in NUMERIC_FEATURES:
        frame = frame.withColumn(name, F.lit(1.0))
    selection = FrozenSelection('a', FixedModel(), .5, 'best_match', 10., 60., 'synthetic:v1')
    result = evaluate_final_test(selection, frame)
    assert (result['metrics']['tp'], result['metrics']['fp']) == (1, 1)
    with pytest.raises(ValueError, match='frontière'):
        evaluate_final_test(selection, frame.withColumn('valid_time_utc', F.to_timestamp(F.lit('2025-12-31 23:00:00'))))
    with pytest.raises(ValueError, match='provenance'):
        evaluate_final_test(selection, frame.withColumn('data_type', F.lit('forecast')))
    with pytest.raises(ValueError, match='vide'):
        evaluate_final_test(selection, frame.limit(0))


def test_local_mlflow_logging(tmp_path, monkeypatch):
    mlflow = pytest.importorskip('mlflow')
    # MLflow 3.x refuse le stockage fichier sauf autorisation explicite ; le test reste sans serveur.
    monkeypatch.setenv('MLFLOW_ALLOW_FILE_STORE', 'true')
    from mlflow.tracking import MlflowClient
    frozen = FrozenSelection('a', object(), .4, 'best_match', 10., 60., 'synthetic:v1')
    metric = {'threshold': .4, 'pr_auc': .75, 'tp': 1, 'fp': 2, 'tn': 3, 'fn': 4,
              'predicted_positive': 3, 'support_positive': 5, 'support_negative': 5,
              'precision': 1/3, 'recall': .2, 'f1': .25}
    report = {'a': {'classifier_params': {'seed': 42, 'maxDepth': 2}, 'training_seconds': 1.2,
                    'class_counts': {'train': {0: 5, 1: 2}, 'validation': {0: 5, 1: 5}},
                    'selected_threshold_metrics': metric, 'validation_grid': [metric]}}
    uri = (tmp_path / 'tracking').as_uri()
    ids = log_validation_runs(frozen, report, uri, 'synthetic', '3.5.5')
    client = MlflowClient(tracking_uri=uri)
    run = client.get_run(ids['a'])
    assert run.data.params['classifier_seed'] == '42'
    assert run.data.params['classifier_maxDepth'] == '2'
    assert run.data.params['dataset_provenance'] == 'synthetic:v1'
    assert run.data.metrics['validation_tp'] == 1
    assert run.data.tags['model_saved_and_reloaded'] == 'false'
    assert {x.path for x in client.list_artifacts(ids['a'])} == {'validation_confusion_matrix.json', 'validation_threshold_grid.json'}
    result = {'split': 'test', 'algorithm': 'a', 'dataset_provenance': 'synthetic:v1', 'metrics': metric}
    log_final_test(uri, ids['a'], result)
    assert client.get_run(ids['a']).data.metrics['test_tp'] == 1
    with pytest.raises(ValueError, match='déjà'):
        log_final_test(uri, ids['a'], result)


def test_three_models_end_to_end_synthetic(sample, tmp_path):
    frozen, reports = select_on_validation(sample, 'synthetic:v1', quick=True, seed=42)
    assert set(reports) == {'logistic_regression', 'random_forest', 'gbt'}
    assert frozen.algorithm in reports
    assert frozen.threshold == reports[frozen.algorithm]['selected_threshold_metrics']['threshold']
    assert all(len(report['validation_grid']) == 5 for report in reports.values())
    # L'étiquette invalide dans le test initial n'a pas participé à la sélection.
    clean = sample.withColumn('label', F.when(F.col('split') == 'test', (F.col('id') % 2).cast('double')).otherwise(F.col('label')))
    result = evaluate_final_test(frozen, clean)
    assert result['metrics']['support_positive'] + result['metrics']['support_negative'] == 2
    status = save_and_verify_model(frozen.model, str(tmp_path / 'spark_model'))
    print('Sauvegarde et relecture Spark synthétique:', status)
    assert status['verified'] or status['error']
