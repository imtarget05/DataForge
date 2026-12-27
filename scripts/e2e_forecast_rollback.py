"""Exercise model rollback using synthetic data and disposable local artifacts only."""
from __future__ import annotations

import hashlib
import io
import json
import os
import tempfile
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

# This E2E is intentionally independent from any configured warehouse and from
# the repository's default model artifacts/MLflow registry.
os.environ.pop('DATAFORGE_DATABASE_URL', None)
os.environ['DATAFORGE_ANALYTICS_TOKEN'] = 'synthetic-rollback-analytics-token'
os.environ['DATAFORGE_MODEL_ADMIN_TOKEN'] = 'synthetic-rollback-admin-token'
os.environ['DATAFORGE_MODEL_ADMIN_IDENTITY'] = 'synthetic-rollback-operator'

from analytics_server import application  # noqa: E402
from retraining import run_candidate_retraining  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


def request(path, method='GET', payload=None, token=None):
    raw = json.dumps(payload).encode() if payload is not None else b''
    environ = {
        'REQUEST_METHOD': method,
        'PATH_INFO': path,
        'QUERY_STRING': '',
        'CONTENT_LENGTH': str(len(raw)),
        'CONTENT_TYPE': 'application/json',
        'wsgi.input': io.BytesIO(raw),
    }
    if token:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    status = []
    body = b''.join(application(
        environ, lambda value, _headers: status.append(int(value.split()[0]))))
    return status[-1], json.loads(body)


def approve(candidate: dict, expected_alias: str | None) -> dict:
    path = Path(candidate['candidate_path'])
    digest = f'sha256:{hashlib.sha256(path.read_bytes()).hexdigest()}'
    endpoint = '/v1/models/DataForgeDailyRevenue/promote'
    body = dict(run_id=candidate['run_id'], expected_current_alias=expected_alias,
                acceptance_report_ref=digest)
    admin = os.environ['DATAFORGE_MODEL_ADMIN_TOKEN']
    for token, payload, expected in (
        (os.environ['DATAFORGE_ANALYTICS_TOKEN'], body, 401),
        (admin, dict(body, approved_by='forged'), 422),
        (admin, dict(body, acceptance_report_ref='sha256:' + '0' * 64), 409),
        (admin, dict(body, expected_current_alias='99999'), 409),
        (admin, body, 200),
    ):
        status, result = request(endpoint, 'POST', payload, token)
        if status != expected:
            raise RuntimeError(f'promotion expected {expected}, got {status}')
    return result


def main() -> int:
    frame = pd.read_csv(ROOT / 'fixtures/forecast_daily_revenue.csv',
                        parse_dates=['event_date'])
    with tempfile.TemporaryDirectory(prefix='dataforge-rollback-') as temporary:
        root = Path(temporary)
        artifacts = root / 'artifacts'
        tracking_uri = f'sqlite:///{root / "mlflow.db"}'
        monitoring_db = root / 'monitoring.sqlite3'
        os.environ['DATAFORGE_ARTIFACTS_DIR'] = str(artifacts)
        os.environ['MLFLOW_TRACKING_URI'] = tracking_uri
        os.environ['DATAFORGE_MONITORING_DB'] = str(monitoring_db)

        import mlflow
        from mlflow.tracking import MlflowClient

        mlflow.set_tracking_uri(tracking_uri)
        registry = MlflowClient()
        first = run_candidate_retraining('drift', frame, artifacts)['candidate']
        first_run = registry.get_run(first['run_id'])
        dataset_digest_matches = (
            first_run.data.params.get('dataset_sha256') == first.get('dataset_sha256') and
            first_run.data.params.get('source') == 'csv_fixture'
        )
        from train_forecast import feature_rows, FEATURES
        rows = feature_rows(frame)
        metrics = first_run.data.metrics
        split = int(metrics['train_rows'])
        changed = frame.copy()
        changed.loc[changed.event_date >= rows.iloc[split].event_date, 'revenue_cents'] += 123
        pd.testing.assert_frame_equal(rows.iloc[:split+1][FEATURES],
                                      feature_rows(changed).iloc[:split+1][FEATURES])
        if not (rows.iloc[split-1].event_date < rows.iloc[split].event_date and
                split + metrics['test_rows'] == len(rows) and
                metrics['candidate_wape'] < metrics['baseline_wape']):
            raise RuntimeError('invalid temporal evaluation')
        print('holdout', split, len(rows)-split, metrics['baseline_wape'], metrics['candidate_wape'])
        first_approval = approve(first, None)
        if first_approval.get('status') != 'promoted':
            raise RuntimeError('synthetic_initial_promotion_failed')
        model_ready_status, model_ready = request('/readyz/model')
        target = (date.fromisoformat(first['last_observed_date']) +
                  timedelta(days=1)).isoformat()
        prediction_payload = {'date': target, 'history': [1000.0] * 14}
        analytics_token = os.environ['DATAFORGE_ANALYTICS_TOKEN']
        first_prediction_status, first_prediction = request(
            '/v1/predict', 'POST', prediction_payload, analytics_token)

        from scripts.check_forecast_release import check_release
        check_release(artifacts / 'forecast_model.json', prediction_payload, first_prediction)
        second = run_candidate_retraining('drift', frame, artifacts)['candidate']
        second_approval = approve(second, str(first['model_version']))
        second_ready_status, second_ready = request('/readyz/model')
        status, served = request('/v1/predict', 'POST', prediction_payload, analytics_token)
        if (status != 200 or served.get('run_id') != second['run_id'] or
                served.get('model_version') != int(second['model_version'])):
            raise RuntimeError('candidate serving identity mismatch')
        print('PASS promotion authorization, schema, digest, alias revision and served v2')
        manifest_path = artifacts / 'forecast_model.json'
        check_release(manifest_path, prediction_payload, served)
        current = json.loads(manifest_path.read_text())
        current['run_id'] = 'wrong-registry-run'
        manifest_path.write_text(json.dumps(current))

        mismatched_ready_status, _ = request('/readyz/model')
        failed_status, _ = request('/v1/predict', 'POST', prediction_payload,
                                   analytics_token)
        rollback_body = {
            'target_version': int(first['model_version']),
            'expected_current_version': int(second['model_version']),
        }
        unauthenticated_status, _ = request(
            '/v1/models/DataForgeDailyRevenue/rollback', 'POST', rollback_body)
        analytics_rollback_status, _ = request(
            '/v1/models/DataForgeDailyRevenue/rollback', 'POST', rollback_body,
            analytics_token)
        rollback_status, rollback = request(
            '/v1/models/DataForgeDailyRevenue/rollback', 'POST', rollback_body,
            os.environ['DATAFORGE_MODEL_ADMIN_TOKEN'])
        restored_status, restored = request(
            '/v1/predict', 'POST', prediction_payload, analytics_token)
        restored_ready_status, _ = request('/readyz/model')
        drift_status, drift = request('/v1/models/drift', token=analytics_token)

        result = {
            'result': 'PASS',
            'isolated_temp_artifacts': True,
            'initial_promotion': first_approval.get('status'),
            'second_promotion': second_approval.get('status'),
            'dataset_digest_matches_tracked_run': dataset_digest_matches,
            'model_ready_status': model_ready_status,
            'model_ready_body': model_ready.get('status'),
            'second_model_ready_status': second_ready_status,
            'second_model_ready_body': second_ready.get('status'),
            'mismatched_manifest_ready_status': mismatched_ready_status,
            'first_prediction_status': first_prediction_status,
            'first_prediction_version': first_prediction.get('model_version'),
            'first_prediction_run_id_matches': first_prediction.get('run_id') == first['run_id'],
            'broken_candidate_prediction_status': failed_status,
            'unauthenticated_rollback_status': unauthenticated_status,
            'analytics_rollback_status': analytics_rollback_status,
            'rollback_status': rollback_status,
            'from_version': rollback.get('from_version'),
            'to_version': rollback.get('to_version'),
            'rollback_audit_status': rollback.get('audit_status'),
            'cleared_monitoring_windows': rollback.get('cleared_monitoring_windows'),
            'restored_prediction_status': restored_status,
            'served_version': restored.get('model_version'),
            'restored_prediction_run_id_matches': restored.get('run_id') == first['run_id'],
            'restored_ready_status': restored_ready_status,
            'drift_status': drift_status,
            'post_rollback_drift_state': drift.get('status'),
            'post_rollback_prediction_windows': drift.get('prediction_windows'),
        }
        expected_version = int(first['model_version'])
        passed = (
            first_approval.get('status') == 'promoted' and
            second_approval.get('status') == 'promoted' and
            dataset_digest_matches and
            model_ready_status == 200 and model_ready.get('status') == 'ready' and
            second_ready_status == 200 and second_ready.get('status') == 'ready' and
            mismatched_ready_status == 503 and
            first_prediction_status == 200 and
            first_prediction.get('model_version') == expected_version and
            first_prediction.get('run_id') == first['run_id'] and
            failed_status == 503 and unauthenticated_status == 401 and
            analytics_rollback_status == 401 and
            rollback_status == 200 and rollback.get('to_version') == expected_version and
            rollback.get('audit_status') == 'recorded' and
            rollback.get('cleared_monitoring_windows', 0) >= 1 and
            restored_status == 200 and restored.get('model_version') == expected_version and
            restored.get('run_id') == first['run_id'] and
            restored_ready_status == 200 and
            drift_status == 200 and drift.get('status') == 'unknown' and
            drift.get('prediction_windows') == 1
        )
        if not passed:
            result['result'] = 'FAIL'
        print(json.dumps(result, sort_keys=True))
        return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
