"""Gel vérifiable du GBT réel, puis évaluation test séparée et à usage unique."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import time

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from common import storage
from common.spark_session import get_spark
from machine_learning.evaluation.evaluate import FrozenSelection, choose_threshold, evaluate_grid
from machine_learning.evaluation.tracking import log_final_test, log_validation_runs
from machine_learning.features.build_features import build_dataset
from machine_learning.inference.build_fact_vigilance import validate_model
from machine_learning.training.build_pipeline import build_pipeline
from machine_learning.training.train_models import prepare_train_validation

NAME = 'r37d6_20261207_01'
ROOT = Path('/opt/meteoroute/artifacts') / NAME
MODEL_PREFIX = f'r37d6/staging/{NAME}/model/'
MODEL_PATH = f's3a://gold/{MODEL_PREFIX.rstrip("/")}'
DATASET = 's3a://gold/ml_r37d3_train_validation_20261207'
SOURCE = 's3a://gold/fact_meteo_hourly'
TEST_PATH = f's3a://gold/r37d6/{NAME}/test_2025'
TRACKING = 'sqlite:////opt/meteoroute/r37d6_tracking_20261207_01/mlflow.db'
PROVENANCE = DATASET + '@delta-version=0'


def write_new(path, data):
    with path.open('x', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2, allow_nan=False)
        f.write('\n')


def model_hashes():
    client = storage.client()
    objects = [x for p in client.get_paginator('list_objects_v2').paginate(Bucket='gold', Prefix=MODEL_PREFIX)
               for x in p.get('Contents', []) if x['Size']]
    if not objects:
        raise ValueError('Aucun objet modèle lisible')
    result = {}
    for obj in objects:
        data = client.get_object(Bucket='gold', Key=obj['Key'])['Body'].read()
        result[obj['Key']] = {'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest()}
    return result


def ensure_empty(prefix):
    c = storage.client()
    if c.list_objects_v2(Bucket='gold', Prefix=prefix, MaxKeys=1).get('KeyCount', 0):
        raise ValueError(f'Préfixe déjà utilisé : {prefix}')


def scored(model, validation):
    return model.transform(validation).select('zone_id', 'valid_time_utc',
        vector_to_array('probability').alias('p'), F.col('prediction').alias('prediction'))


def freeze(spark):
    ensure_empty(MODEL_PREFIX)
    ROOT.mkdir(parents=True, exist_ok=False)
    df = spark.read.format('delta').option('versionAsOf', 0).load(DATASET)
    train, validation, counts = prepare_train_validation(df)
    pipeline = build_pipeline('gbt', quick=True, seed=42)
    start = time.perf_counter(); model = pipeline.fit(train); elapsed = time.perf_counter() - start
    prediction = model.transform(validation)
    grid = evaluate_grid(prediction)
    choice = choose_threshold(grid)
    if choice is None or grid[0]['pr_auc'] is None:
        raise ValueError('Sélection validation impossible')
    if abs(grid[0]['pr_auc'] - 0.7777228668994491) > 0.005:
        raise ValueError('PR-AUC GBT incohérente avec le run quick précédent')
    frozen = FrozenSelection('gbt', model, choice['threshold'], 'best_match', 10.0, 50.0, PROVENANCE)
    validate_model(frozen)
    print('R37D6_VALIDATION=' + json.dumps({'training_seconds': elapsed, 'counts': counts,
        'grid': grid, 'selected': choice}, ensure_ascii=False), flush=True)
    # Le préfixe staging ne constitue pas un marqueur de publication.
    model.write().save(MODEL_PATH)
    loaded = PipelineModel.load(MODEL_PATH)
    validate_model(FrozenSelection('gbt', loaded, choice['threshold'], 'best_match', 10.0, 50.0, PROVENANCE))
    raw_validation = df.filter(F.col('split') == 'validation')
    before = scored(model, raw_validation).alias('before')
    after = scored(loaded, raw_validation).alias('after')
    comparison = before.join(after, ['zone_id', 'valid_time_utc'], 'full')
    changed = (F.col('before.p').isNull() | F.col('after.p').isNull() |
               ~F.col('before.p').eqNullSafe(F.col('after.p')) |
               ~F.col('before.prediction').eqNullSafe(F.col('after.prediction')))
    if comparison.filter(changed).limit(1).count() or comparison.count() != sum(counts['validation'].values()):
        raise ValueError('Prédictions ou probabilités différentes après relecture')
    metrics05 = next(item for item in grid if item['threshold'] == 0.5)
    classifier = pipeline.getStages()[-1]
    params = {p.name: v for p, v in classifier.extractParamMap().items()}
    report = {'classifier_params': params, 'training_seconds': elapsed, 'class_counts': counts,
              'validation_metrics': {k: metrics05[k] for k in ('pr_auc', 'precision', 'recall', 'f1')},
              'validation_grid': grid, 'selected_threshold_metrics': choice}
    runs = log_validation_runs(frozen, {'gbt': report}, TRACKING, NAME, spark.version)
    manifest = {'state': 'verified_in_process', 'created_at_utc': datetime.now(timezone.utc).isoformat(),
        'algorithm': 'gbt', 'quick': True, 'seed': 42, 'classifier_params': params,
        'model_path': MODEL_PATH, 'model_hashes': model_hashes(), 'model_version': NAME,
        'source_fact': SOURCE + '@delta-version=1', 'training_dataset': PROVENANCE,
        'source_model': 'best_match', 'precip_threshold_mm': 10.0, 'gust_threshold_kmh': 50.0,
        'threshold': choice['threshold'], 'threshold_rule': 'max_validation_f1_then_nearest_0.5_then_lower',
        'validation_grid': grid, 'validation_counts': counts['validation'], 'training_counts': counts['train'],
        'validation_predictions_compared': sum(counts['validation'].values()),
        'prediction_mismatches': 0, 'mlflow_tracking_uri': TRACKING, 'mlflow_run_id': runs['gbt']}
    write_new(ROOT / 'selection_manifest.json', manifest)
    print('R37D6_FREEZE=' + json.dumps({'model_path': MODEL_PATH, 'mlflow_run_id': runs['gbt'],
        'manifest': str(ROOT / 'selection_manifest.json'), 'threshold': choice['threshold'],
        'model_objects': len(manifest['model_hashes'])}, ensure_ascii=False), flush=True)


def recover(spark):
    """Récupère le modèle existant sans réentraîner ni écraser les artefacts partiels."""
    import mlflow
    from mlflow.tracking import MlflowClient
    if (ROOT / 'selection_manifest.json').exists() or (ROOT / 'freeze_complete.json').exists():
        raise ValueError('Une sélection existe déjà')
    log = Path('/opt/meteoroute/tests/integration/r37d6_freeze.log').read_text(encoding='utf-16')
    lines = [line.split('R37D6_VALIDATION=', 1)[1] for line in log.splitlines() if 'R37D6_VALIDATION=' in line]
    if len(lines) != 1:
        raise ValueError('Journal de validation précédent introuvable ou ambigu')
    previous = json.loads(lines[0])
    hashes = model_hashes()
    model = PipelineModel.load(MODEL_PATH)
    frozen = FrozenSelection('gbt', model, 0.3, 'best_match', 10.0, 50.0, PROVENANCE)
    validate_model(frozen)
    trees = model.stages[-1].trees
    if len(trees) != 3 or any(tree.depth > 2 for tree in trees):
        raise ValueError('Le modèle rechargé ne respecte pas la configuration GBT quick')
    classifier_model = model.stages[-1]
    if classifier_model.hasParam('seed') and classifier_model.getOrDefault('seed') != 42:
        raise ValueError('Seed du modèle rechargé incorrecte')
    df = spark.read.format('delta').option('versionAsOf', 0).load(DATASET)
    _, validation, counts = prepare_train_validation(df)
    grid = evaluate_grid(model.transform(validation))
    comparable_counts = {split: {str(label): count for label, count in classes.items()}
                         for split, classes in counts.items()}
    if comparable_counts != previous['counts'] or choose_threshold(grid)['threshold'] != 0.3:
        raise ValueError('Effectifs ou seuil différents de la validation initiale')
    for actual, expected in zip(grid, previous['grid']):
        for key in ('threshold', 'tp', 'fp', 'tn', 'fn'):
            if actual[key] != expected[key]:
                raise ValueError('Matrice ou seuil différents de la validation initiale')
        if abs(actual['pr_auc'] - expected['pr_auc']) > 1e-10:
            raise ValueError('PR-AUC différente de la validation initiale')
    pipeline = build_pipeline('gbt', quick=True, seed=42)
    params = {p.name: v for p, v in pipeline.getStages()[-1].extractParamMap().items()}
    choice = choose_threshold(grid)
    metrics05 = next(item for item in grid if item['threshold'] == 0.5)
    report = {'classifier_params': params, 'training_seconds': previous['training_seconds'],
              'class_counts': counts, 'validation_metrics': metrics05,
              'validation_grid': grid, 'selected_threshold_metrics': choice}
    client = MlflowClient(tracking_uri=TRACKING)
    if client.get_experiment_by_name(NAME) is None:
        client.create_experiment(NAME, artifact_location='file:///opt/meteoroute/r37d6_tracking_20261207_01/mlflow_artifacts')
    runs = log_validation_runs(frozen, {'gbt': report}, TRACKING, NAME, spark.version)
    rid = runs['gbt']
    for key, value in {'model_path': MODEL_PATH, 'model_version': NAME, 'dataset_delta_version': '0',
                       'source_fact_delta_version': '1', 'quick': 'true', 'seed': '42'}.items():
        client.log_param(rid, key, value)
    manifest = {'state': 'verified_in_process', 'created_at_utc': datetime.now(timezone.utc).isoformat(),
        'algorithm': 'gbt', 'quick': True, 'seed': 42, 'classifier_params': params,
        'model_path': MODEL_PATH, 'model_hashes': hashes, 'model_version': NAME,
        'source_fact': SOURCE + '@delta-version=1', 'training_dataset': PROVENANCE,
        'source_model': 'best_match', 'precip_threshold_mm': 10.0, 'gust_threshold_kmh': 50.0,
        'threshold': 0.3, 'threshold_rule': 'max_validation_f1_then_nearest_0.5_then_lower',
        'validation_grid': grid, 'validation_counts': counts['validation'], 'training_counts': counts['train'],
        'validation_predictions_compared': sum(counts['validation'].values()), 'prediction_mismatches': 0,
        'mlflow_tracking_uri': TRACKING, 'mlflow_run_id': rid}
    write_new(ROOT / 'selection_manifest.json', manifest)
    print('R37D6_RECOVER=' + json.dumps({'run_id': rid, 'model_objects': len(hashes), 'selected': choice}), flush=True)


def verify(spark):
    from mlflow.tracking import MlflowClient
    manifest = json.loads((ROOT / 'selection_manifest.json').read_text(encoding='utf-8'))
    if manifest['state'] != 'verified_in_process' or manifest['model_path'] != MODEL_PATH or manifest['model_hashes'] != model_hashes():
        raise ValueError('Manifeste ou empreintes modèle incohérents')
    model = PipelineModel.load(MODEL_PATH)
    frozen = FrozenSelection('gbt', model, manifest['threshold'], 'best_match', 10.0, 50.0, PROVENANCE)
    validate_model(frozen)
    client = MlflowClient(tracking_uri=TRACKING)
    run = client.get_run(manifest['mlflow_run_id'])
    artifacts = {a.path for a in client.list_artifacts(manifest['mlflow_run_id'])}
    if (run.data.tags.get('selected') != 'true' or run.data.params.get('algorithm') != 'gbt' or
        float(run.data.params['selected_decision_threshold']) != manifest['threshold'] or
        not {'validation_threshold_grid.json', 'validation_confusion_matrix.json'} <= artifacts):
        raise ValueError('Run MLflow persistant incomplet')
    client.set_tag(manifest['mlflow_run_id'], 'model_saved_and_reloaded', 'true')
    client.log_dict(manifest['mlflow_run_id'], manifest, 'selection_manifest.json')
    # Marqueur écrit uniquement depuis un nouveau conteneur après relecture et contrôle des objets.
    digest = hashlib.sha256((ROOT / 'selection_manifest.json').read_bytes()).hexdigest()
    marker = {'state': 'complete', 'manifest_sha256': digest, 'mlflow_run_id': manifest['mlflow_run_id'],
              'verified_at_utc': datetime.now(timezone.utc).isoformat()}
    write_new(ROOT / 'freeze_complete.json', marker)
    print('R37D6_VERIFIED=' + json.dumps(marker), flush=True)


def test(spark):
    from mlflow.tracking import MlflowClient
    marker = json.loads((ROOT / 'freeze_complete.json').read_text(encoding='utf-8'))
    raw = (ROOT / 'selection_manifest.json').read_bytes()
    manifest = json.loads(raw)
    if (marker['state'] != 'complete' or marker['manifest_sha256'] != hashlib.sha256(raw).hexdigest()
            or manifest['model_hashes'] != model_hashes()):
        raise ValueError('Gel ou contenu modèle non vérifié')
    client = MlflowClient(tracking_uri=TRACKING)
    run = client.get_run(manifest['mlflow_run_id'])
    if run.data.tags.get('model_saved_and_reloaded') != 'true' or run.data.tags.get('test_evaluated') == 'true':
        raise ValueError('Gel MLflow absent ou test déjà évalué')
    model = PipelineModel.load(MODEL_PATH)
    frozen = FrozenSelection('gbt', model, manifest['threshold'], 'best_match', 10.0, 50.0, PROVENANCE)
    validate_model(frozen)
    ensure_empty(f'r37d6/{NAME}/test_2025/')
    # Verrou persistant créé avant toute lecture de 2025 ; aucun retry implicite.
    write_new(ROOT / 'test_started.json', {'started_at_utc': datetime.now(timezone.utc).isoformat(),
        'model_hash_manifest_sha256': marker['manifest_sha256'], 'threshold': frozen.threshold})
    source = spark.read.format('delta').option('versionAsOf', 1).load(SOURCE).filter(
        (F.col('valid_time_utc') >= F.lit('2024-12-31 18:00:00').cast('timestamp')) &
        (F.col('valid_time_utc') < F.lit('2026-01-01 00:00:00').cast('timestamp')))
    dataset = build_dataset(source, frozen.gust_threshold_kmh, frozen.precip_threshold_mm, frozen.source_model)
    eligible = dataset.filter((F.col('split') == 'test') & F.col('training_eligible'))
    eligible.write.format('delta').mode('errorifexists').save(TEST_PATH)
    saved = spark.read.format('delta').load(TEST_PATH)
    if saved.filter((F.col('valid_time_utc') < '2025-01-01') | (F.col('label_horizon_end_utc') >= '2026-01-01') |
                    ~F.col('split').eqNullSafe(F.lit('test')) | ~F.col('data_type').eqNullSafe(F.lit('historical')) |
                    ~F.col('source_model').eqNullSafe(F.lit(frozen.source_model)) | F.col('label').isNull() |
                    ~F.col('label').isin(0, 1)).limit(1).count():
        raise ValueError('Frontière test invalide')
    if saved.groupBy('zone_id', 'valid_time_utc', 'source_model').count().filter(F.col('count') > 1).limit(1).count():
        raise ValueError('Clés test dupliquées')
    predictions = model.transform(saved.withColumn('label', F.col('label').cast('double'))).cache()
    metrics = evaluate_grid(predictions, (frozen.threshold,))[0]
    if metrics['support_positive'] + metrics['support_negative'] == 0:
        raise ValueError('Aucune ligne test admissible')
    zones = [r[0] for r in predictions.select('zone_id').distinct().orderBy('zone_id').collect()]
    per_zone = {z: evaluate_grid(predictions.filter(F.col('zone_id') == z), (frozen.threshold,))[0] for z in zones}
    result = {'split': 'test', 'algorithm': 'gbt', 'dataset_provenance': PROVENANCE,
              'test_dataset': TEST_PATH + '@delta-version=0', 'metrics': metrics, 'by_zone': per_zone}
    write_new(ROOT / 'test_result.json', result)
    log_final_test(TRACKING, manifest['mlflow_run_id'], result)
    client.log_dict(manifest['mlflow_run_id'], per_zone, 'final_test_by_zone.json')
    predictions.unpersist()
    print('R37D6_TEST=' + json.dumps(result, ensure_ascii=False), flush=True)


def main():
    p = argparse.ArgumentParser(); p.add_argument('stage', choices=['freeze', 'recover', 'verify', 'test'])
    args = p.parse_args(); spark = get_spark('r37d6_' + args.stage)
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        {'freeze': freeze, 'recover': recover, 'verify': verify, 'test': test}[args.stage](spark)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
