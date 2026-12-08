"""Publication séquentielle pilote puis historique 2025 du modèle déjà gelé."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from common import storage
from common.spark_session import get_spark
from machine_learning.evaluation.evaluate import FrozenSelection
from machine_learning.evaluation.r37d6_finalize import model_hashes
from machine_learning.inference.build_fact_vigilance import (
    FACT_KEY, build_fact_vigilance, publish_run, read_complete_run, validate_model)

ROOT = Path('/opt/meteoroute/artifacts/r37d6_20261207_01')
SOURCE = 's3a://gold/fact_meteo_hourly'
MODEL = 's3a://gold/r37d6/staging/r37d6_20261207_01/model'
CONFIG = {
    'pilot': ('r37d7_20261207_pilot_01', 's3a://gold/r37d7/pilot/fact_vigilance',
              's3a://gold/r37d7/pilot/fact_vigilance_manifest', '2025-01-02'),
    'full': ('r37d7_20261207_full_01', 's3a://gold/fact_vigilance',
             's3a://gold/fact_vigilance_manifest', '2026-01-01'),
}


def frozen_selection():
    raw = (ROOT / 'selection_manifest.json').read_bytes()
    manifest = json.loads(raw)
    marker = json.loads((ROOT / 'freeze_complete.json').read_text(encoding='utf-8'))
    assert marker['state'] == 'complete' and marker['manifest_sha256'] == hashlib.sha256(raw).hexdigest()
    assert marker['mlflow_run_id'] == manifest['mlflow_run_id'] == '9793d15c59a54a299b98cba7e920c8a1'
    assert manifest['model_path'] == MODEL and manifest['source_fact'] == SOURCE + '@delta-version=1'
    assert manifest['algorithm'] == 'gbt' and manifest['seed'] == 42 and manifest['quick'] is True
    assert manifest['threshold'] == 0.3 and manifest['precip_threshold_mm'] == 10.0
    assert manifest['gust_threshold_kmh'] == 50.0 and manifest['source_model'] == 'best_match'
    assert manifest['classifier_params']['maxDepth'] == 2 and manifest['classifier_params']['maxIter'] == 3
    assert manifest['model_hashes'] == model_hashes()
    model = PipelineModel.load(MODEL)
    selection = FrozenSelection('gbt', model, 0.3, 'best_match', 10.0, 50.0, manifest['training_dataset'])
    validate_model(selection)
    classifier = model.stages[-1]
    assert len(classifier.trees) == 3 and all(tree.depth <= 2 for tree in classifier.trees)
    if classifier.hasParam('seed'):
        assert classifier.getOrDefault('seed') == 42
    return selection, manifest


def empty_path(path):
    bucket, prefix = path.removeprefix('s3a://').split('/', 1)
    result = storage.client().list_objects_v2(Bucket=bucket, Prefix=prefix.rstrip('/') + '/', MaxKeys=1)
    if result.get('KeyCount', 0):
        raise ValueError('Destination non vide : ' + path)


def check(df, run, end, manifest):
    invalid = (F.col('run_id').isNull() | (F.col('run_id') != run) | F.col('zone_id').isNull() |
        F.col('decision_time_utc').isNull() | (F.col('decision_time_utc') < F.lit('2025-01-01').cast('timestamp')) |
        (F.col('decision_time_utc') >= F.lit(end).cast('timestamp')) |
        (F.col('decision_time_utc') != F.date_trunc('hour', 'decision_time_utc')) |
        ~F.col('horizon_start_utc').eqNullSafe(F.col('decision_time_utc') + F.expr('INTERVAL 1 HOUR')) |
        ~F.col('horizon_end_utc').eqNullSafe(F.col('decision_time_utc') + F.expr('INTERVAL 3 HOURS')) |
        F.col('positive_probability').isNull() | F.isnan('positive_probability') |
        ~F.col('positive_probability').between(0., 1.) |
        ~F.col('decision_threshold').eqNullSafe(F.lit(0.3)) |
        ~F.col('predicted_class').eqNullSafe((F.col('positive_probability') >= 0.3).cast('int')) |
        ~F.col('data_type').eqNullSafe(F.lit('historical_replay')) |
        ~F.col('weather_source_model').eqNullSafe(F.lit('best_match')) |
        ~F.col('algorithm').eqNullSafe(F.lit('gbt')) |
        ~F.col('model_id').eqNullSafe(F.lit(manifest['mlflow_run_id'])) |
        ~F.col('model_version').eqNullSafe(F.lit(manifest['model_version'])) |
        ~F.col('dataset_version').eqNullSafe(F.lit(manifest['source_fact'])) |
        ~F.col('training_dataset_provenance').eqNullSafe(F.lit(manifest['training_dataset'])) |
        ~F.col('precip_threshold_mm').eqNullSafe(F.lit(10.0)) |
        ~F.col('gust_threshold_kmh').eqNullSafe(F.lit(50.0)))
    if df.filter(F.coalesce(invalid, F.lit(True))).limit(1).count():
        raise ValueError('Contrôle de contenu ou provenance invalide')
    if df.groupBy(*FACT_KEY).count().filter(F.col('count') != 1).limit(1).count():
        raise ValueError('Clés de fait dupliquées')
    stats = df.agg(F.count('*').alias('rows'), F.countDistinct('zone_id').alias('zones'),
                   F.min('decision_time_utc').cast('string').alias('min_utc'),
                   F.max('decision_time_utc').cast('string').alias('max_utc'),
                   F.sum('predicted_class').alias('predicted_positive')).first().asDict()
    if stats['zones'] != 15 or not stats['rows']:
        raise ValueError('Couverture des 15 zones non vérifiée')
    stats['schema'] = df.schema.jsonValue()
    return stats


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('stage', choices=['publish', 'verify'])
    parser.add_argument('batch', choices=list(CONFIG))
    args = parser.parse_args()
    run, fact_path, manifest_path, end = CONFIG[args.batch]
    spark = get_spark('r37d7_' + args.stage + '_' + args.batch)
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        selection, manifest = frozen_selection()
        if args.stage == 'publish':
            empty_path(fact_path)
            empty_path(manifest_path)
            source = spark.read.format('delta').option('versionAsOf', 1).load(SOURCE).filter(
                (F.col('valid_time_utc') >= F.lit('2024-12-31 18:00:00').cast('timestamp')) &
                (F.col('valid_time_utc') < F.lit(end).cast('timestamp')))
            facts, counts = build_fact_vigilance(source, selection, run_id=run,
                model_id=manifest['mlflow_run_id'], model_version=manifest['model_version'],
                dataset_version=manifest['source_fact'], published_at_utc=datetime.now(timezone.utc),
                mode='historical_replay')
            facts = facts.filter(F.col('decision_time_utc') >= F.lit('2025-01-01').cast('timestamp'))
            facts = facts.persist(StorageLevel.MEMORY_AND_DISK)
            stats = check(facts, run, end, manifest)
            print('R37D7_PREPUBLICATION=' + json.dumps({'run_id': run, 'stats': stats, 'input_counts': counts}), flush=True)
            publish_run(facts, fact_path, manifest_path)
            facts.unpersist()
        else:
            facts = read_complete_run(spark, fact_path, manifest_path, run).persist(StorageLevel.MEMORY_AND_DISK)
            stats = check(facts, run, end, manifest)
            # Rejeu identique : publish_run vérifie le contenu avant de ne rien écrire.
            publish_run(facts, fact_path, manifest_path)
            print('R37D7_VERIFIED=' + json.dumps({'run_id': run, 'fact_path': fact_path,
                  'manifest_path': manifest_path, 'stats': stats, 'identical_replay': 'ok'}), flush=True)
            facts.unpersist()
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
