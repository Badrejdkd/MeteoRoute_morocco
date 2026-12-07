"""Vérifie le gel et le rapport test persistants sans recalculer les prédictions."""
import hashlib
import json
from pathlib import Path

from mlflow.tracking import MlflowClient

root = Path('/opt/meteoroute/artifacts/r37d6_20261207_01')
manifest_bytes = (root / 'selection_manifest.json').read_bytes()
manifest = json.loads(manifest_bytes)
marker = json.loads((root / 'freeze_complete.json').read_text(encoding='utf-8'))
result = json.loads((root / 'test_result.json').read_text(encoding='utf-8'))
client = MlflowClient(tracking_uri=manifest['mlflow_tracking_uri'])
run = client.get_run(manifest['mlflow_run_id'])
artifacts = {entry.path for entry in client.list_artifacts(run.info.run_id)}
assert marker['manifest_sha256'] == hashlib.sha256(manifest_bytes).hexdigest()
assert marker['mlflow_run_id'] == run.info.run_id
assert run.data.tags.get('model_saved_and_reloaded') == 'true'
assert run.data.tags.get('test_evaluated') == 'true'
assert {'selection_manifest.json', 'final_test_report.json', 'final_test_by_zone.json'} <= artifacts
for name, value in result['metrics'].items():
    if value is not None:
        assert abs(run.data.metrics['test_' + name] - value) < 1e-10
artifact = Path(client.download_artifacts(run.info.run_id, 'final_test_report.json'))
assert json.loads(artifact.read_text(encoding='utf-8')) == result
print('POSTCHECK_OK', run.info.run_id, 'zones=', len(result['by_zone']))
