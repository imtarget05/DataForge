if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter, test

@data_exporter
def register_forecast_model(df, **kwargs):
    import json
    import os
    import subprocess
    import sys
    import tempfile
    from pathlib import Path
    root = Path.cwd()
    trainer = os.environ.get('DATAFORGE_ML_PYTHON', sys.executable)
    artifacts = Path(os.environ.get('DATAFORGE_ARTIFACTS_DIR', str(root / 'artifacts')))
    candidate_dir = artifacts / 'candidates'
    before = {path.resolve() for path in candidate_dir.glob('*.json')} if candidate_dir.is_dir() else set()
    with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', dir=root, delete=False) as handle:
        temp_path = Path(handle.name)
    try:
        df[['event_date', 'revenue_cents']].to_csv(temp_path, index=False, date_format='%Y-%m-%d')
        trainer_env = os.environ.copy()
        manifest = artifacts / 'forecast_model.json'
        if not trainer_env.get('MLFLOW_TRACKING_URI') and manifest.is_file():
            trainer_env['MLFLOW_TRACKING_URI'] = json.loads(manifest.read_text())['tracking_uri']
        completed = subprocess.run(
            [trainer, str(root / 'train_forecast.py'), '--input', str(temp_path), '--candidate-only',
             '--artifacts-dir', str(artifacts)],
            cwd=root, env=trainer_env, check=False, capture_output=True, text=True, timeout=300,
        )
        if completed.returncode:
            raise RuntimeError(f"Forecast trainer failed with exit code {completed.returncode}")
        candidates = [path for path in candidate_dir.glob('*.json') if path.resolve() not in before]
        if len(candidates) != 1:
            raise RuntimeError('Forecast trainer did not create exactly one new candidate manifest')
        candidate = json.loads(candidates[0].read_text())
        return {'status': 'pending_approval', 'candidate': candidate}
    finally:
        temp_path.unlink(missing_ok=True)

@test
def test_registered_model(output):
    candidate = output['candidate']
    assert output['status'] == 'pending_approval'
    assert candidate['model_name'] == 'DataForgeDailyRevenue'
    assert int(candidate['model_version']) > 0
    assert candidate['promotion_status'] == 'pending_approval'
    assert candidate['metrics']['candidate_wape'] < candidate['metrics']['baseline_wape']
