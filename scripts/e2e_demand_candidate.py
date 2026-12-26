"""Register and verify a pending demand candidate in disposable MLflow state."""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from train_demand_forecast import (
    CUTOFF_POLICY, FEATURES, HORIZON_DAYS, MODEL_NAME, FEATURE_VERSION,
    TARGET, TARGET_DEFINITION, synthetic_demand_fixture, train_candidate,
)


def main() -> int:
    if os.environ.get('MLFLOW_TRACKING_URI'):
        raise RuntimeError('demand_e2e_requires_isolated_tracking')
    with tempfile.TemporaryDirectory(prefix='dataforge-demand-candidate-') as root:
        manifest = train_candidate(
            synthetic_demand_fixture(), Path(root), source='synthetic_fixture')
        saved = json.loads(Path(manifest['candidate_path']).read_text())
        if saved != manifest:
            raise AssertionError('demand_candidate_manifest_mismatch')
        if (manifest['model_name'] != MODEL_NAME or
                manifest['feature_version'] != FEATURE_VERSION or
                manifest['features'] != FEATURES or
                manifest['target'] != TARGET or
                manifest['target_definition'] != TARGET_DEFINITION or
                manifest['horizon_days'] != HORIZON_DAYS or
                manifest['cutoff_policy'] != CUTOFF_POLICY or
                manifest['holdout_start'] != manifest['metrics']['test_start'] or
                manifest['holdout_end'] != manifest['metrics']['test_end'] or
                manifest['promotion_status'] != 'pending_approval' or
                manifest['metrics']['candidate_wape'] >=
                manifest['metrics']['baseline_wape']):
            raise AssertionError('demand_candidate_quality_gate_failed')
        import mlflow
        client = mlflow.MlflowClient(tracking_uri=manifest['tracking_uri'])
        version = client.get_model_version(MODEL_NAME, manifest['model_version'])
        if version.run_id != manifest['run_id']:
            raise AssertionError('demand_candidate_registry_mismatch')
        print(json.dumps({
            'result': 'PASS', 'model_name': MODEL_NAME,
            'model_version': manifest['model_version'],
            'target': manifest['target'],
            'target_definition': manifest['target_definition'],
            'horizon_days': manifest['horizon_days'],
            'holdout_start': manifest['holdout_start'],
            'holdout_end': manifest['holdout_end'],
            'baseline_wape': manifest['metrics']['baseline_wape'],
            'candidate_wape': manifest['metrics']['candidate_wape'],
            'promotion_status': manifest['promotion_status'],
        }, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
