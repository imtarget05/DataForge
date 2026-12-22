import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import analytics_server


def request(path, *, method='GET', payload=None, token='synthetic-token'):
    raw = json.dumps(payload).encode() if payload is not None else b''
    status = []

    def start_response(value, _headers):
        status.append(value)

    environ = {
        'PATH_INFO': path,
        'REQUEST_METHOD': method,
        'QUERY_STRING': '',
        'CONTENT_LENGTH': str(len(raw)),
        'CONTENT_TYPE': 'application/json',
        'HTTP_AUTHORIZATION': f'Bearer {token}' if token else '',
        'wsgi.input': io.BytesIO(raw),
    }
    body = b''.join(analytics_server.application(environ, start_response))
    return int(status[-1].split()[0]), json.loads(body)


class ModelManifestPathTests(unittest.TestCase):
    def test_prediction_and_drift_use_configured_artifact_directory(self):
        with tempfile.TemporaryDirectory() as temporary, \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': temporary}), \
                patch.object(analytics_server, '_authorized', return_value=True):
            self.assertEqual(analytics_server._forecast_manifest_path(),
                             Path(temporary).resolve() / 'forecast_model.json')
            prediction_status, prediction = request(
                '/v1/predict', method='POST',
                payload={'date': '2025-07-30', 'history': [1000.0] * 14})
            drift_status, drift = request('/v1/models/drift')

        self.assertEqual((prediction_status, prediction),
                         (503, {'error': 'model_unavailable'}))
        self.assertEqual((drift_status, drift),
                         (503, {'error': 'model_unavailable'}))

    def test_rollback_uses_configured_artifact_directory(self):
        with tempfile.TemporaryDirectory() as temporary, \
                patch.dict('os.environ', {
                    'DATAFORGE_ARTIFACTS_DIR': temporary,
                    'DATAFORGE_MODEL_ADMIN_TOKEN': 'synthetic-admin-token',
                }):
            status, body = request(
                '/v1/models/DataForgeDailyRevenue/rollback', method='POST',
                payload={'target_version': 1, 'expected_current_version': 2},
                token='synthetic-admin-token')

        self.assertEqual((status, body), (503, {'error': 'rollback_unavailable'}))

    def test_model_readiness_fails_closed_without_manifest_or_matching_registry_identity(self):
        manifest = {
            'model_name': 'DataForgeDailyRevenue', 'model_version': 4,
            'run_id': 'synthetic-run', 'tracking_uri': 'sqlite:///synthetic.db',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'feature_version': 'daily-revenue-lag-v1',
        }
        with tempfile.TemporaryDirectory() as temporary, \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': temporary}):
            self.assertEqual(request('/readyz/model'),
                             (503, {'status': 'not_ready'}))

            manifest_path = Path(temporary) / 'forecast_model.json'
            manifest_path.write_text(json.dumps(manifest))
            registered = type('RegisteredVersion', (), {
                'version': '4', 'run_id': 'synthetic-run',
                'source': 'runs:/synthetic-run/model',
            })()
            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient') as client_factory, \
                    patch('mlflow.sklearn.load_model', return_value=Mock()) as load_model:
                client_factory.return_value.get_model_version.return_value = registered
                self.assertEqual(request('/readyz/model'),
                                 (200, {'status': 'ready'}))
                self.assertEqual(request('/readyz/model'),
                                 (200, {'status': 'ready'}))
                load_model.assert_called_once_with('runs:/synthetic-run/model')

                registered.run_id = 'different-run'
                self.assertEqual(request('/readyz/model'),
                                 (503, {'status': 'not_ready'}))
                load_model.assert_called_once_with('runs:/synthetic-run/model')

                failing_manifest = {**manifest, 'model_version': 5,
                                    'run_id': 'failing-model-run'}
                manifest_path.write_text(json.dumps(failing_manifest))
                registered.version = '5'
                registered.run_id = 'failing-model-run'
                load_model.side_effect = RuntimeError('synthetic_model_load_failed')
                self.assertEqual(request('/readyz/model'),
                                 (503, {'status': 'not_ready'}))


if __name__ == '__main__':
    unittest.main()
