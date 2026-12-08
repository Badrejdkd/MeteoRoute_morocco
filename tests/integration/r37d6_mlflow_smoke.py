"""Test séquentiel du stockage SQLite MLflow persistant, sans Spark ni serveur."""
import argparse
import json
from pathlib import Path

import mlflow
from mlflow.tracking import MlflowClient

ROOT = Path('/opt/meteoroute/r37d6_tracking_20261207_01')
URI = 'sqlite:////opt/meteoroute/r37d6_tracking_20261207_01/mlflow.db'
ARTIFACT_ROOT = (ROOT / 'mlflow_artifacts').as_uri()
MARKER = ROOT / 'smoke_run.json'


def main():
    p = argparse.ArgumentParser(); p.add_argument('stage', choices=['create', 'verify']); a = p.parse_args()
    if a.stage == 'create':
        ROOT.mkdir(parents=False, exist_ok=True)
        if MARKER.exists() or (ROOT / 'mlflow.db').exists():
            raise ValueError('Le stockage du smoke test existe déjà')
        mlflow.set_tracking_uri(URI)
        experiment = mlflow.create_experiment('r37d6_sqlite_smoke', artifact_location=ARTIFACT_ROOT)
        with mlflow.start_run(experiment_id=experiment, run_name='storage_smoke') as run:
            mlflow.set_tag('purpose', 'r37d6_smoke')
            mlflow.log_param('parameter', 'verified')
            mlflow.log_metric('metric', 0.75)
            mlflow.log_dict({'message': 'persistent'}, 'smoke.json')
            rid = run.info.run_id
        with MARKER.open('x', encoding='utf-8') as f:
            json.dump({'run_id': rid, 'experiment_id': experiment}, f)
        print('SMOKE_CREATED', rid, flush=True)
    else:
        record = json.loads(MARKER.read_text(encoding='utf-8'))
        client = MlflowClient(tracking_uri=URI)
        run = client.get_run(record['run_id'])
        artifact = Path(client.download_artifacts(record['run_id'], 'smoke.json'))
        if not (run.info.status == 'FINISHED' and run.data.tags['purpose'] == 'r37d6_smoke' and
                run.data.params['parameter'] == 'verified' and run.data.metrics['metric'] == 0.75 and
                json.loads(artifact.read_text(encoding='utf-8')) == {'message': 'persistent'}):
            raise ValueError('Run ou artefact persistant incohérent')
        print('SMOKE_VERIFIED', record['run_id'], flush=True)


if __name__ == '__main__':
    main()
