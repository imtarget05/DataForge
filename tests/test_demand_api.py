"""In-process demand prediction API contracts with synthetic manifests only."""
from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from analytics_server import application
from tests.test_demand_inference import valid_manifest


def call_demand(payload, *, token='synthetic-token'):
    raw = json.dumps(payload).encode()
    responses = []

    def start_response(status, _headers):
        responses.append(status)

    environ = {
        'PATH_INFO': '/v1/predict/demand', 'REQUEST_METHOD': 'POST',
        'CONTENT_LENGTH': str(len(raw)), 'wsgi.input': io.BytesIO(raw),
    }
    if token is not None:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    body = b''.join(application(environ, start_response))
    return responses[-1], json.loads(body)


def call_readiness():
    responses = []

    def start_response(status, _headers):
        responses.append(status)

    body = b''.join(application({
        'PATH_INFO': '/readyz/demand', 'REQUEST_METHOD': 'GET',
    }, start_response))
    return responses[-1], json.loads(body)


def request(*, product_key=1, date_value='2026-05-01', history_start='2026-04-17',
            history_end='2026-04-30'):
    return {'product_key': product_key, 'date': date_value,
            'history_start_date': history_start, 'history_end_date': history_end,
            'history': list(range(14))}


class DemandApiTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='dataforge-demand-api-')
        self.addCleanup(self.temporary.cleanup)
        self.artifacts = Path(self.temporary.name)
        self.manifest_path = self.artifacts / 'demand_model.json'

    def write_manifest(self, payload=None):
        self.manifest_path.write_text(json.dumps(payload or valid_manifest()))

    def test_requires_authentication_before_opening_manifest(self):
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('analytics_server._load_verified_demand_model') as load_model:
            status, body = call_demand(request(), token=None)
        self.assertEqual(status, '401 Unauthorized')
        self.assertEqual(body, {'error': 'unauthorized'})
        load_model.assert_not_called()

    def test_rejects_invalid_request_before_loading_model(self):
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('analytics_server._load_verified_demand_model') as load_model:
            status, body = call_demand({**request(), 'unexpected': True})
        self.assertEqual(status, '422 Unprocessable Entity')
        self.assertEqual(body, {'error': 'invalid_demand_prediction_request'})
        load_model.assert_not_called()

    def test_missing_or_invalid_promoted_manifest_fails_closed(self):
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}):
            status, body = call_demand(request())
            self.assertEqual(status, '503 Service Unavailable')
            self.assertEqual(body, {'error': 'demand_model_unavailable'})
            invalid = valid_manifest()
            invalid['promotion_status'] = 'pending_approval'
            self.write_manifest(invalid)
            status, body = call_demand(request())
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, {'error': 'demand_model_unavailable'})

    def test_short_history_manifest_fails_closed_before_registry_access(self):
        manifest = valid_manifest()
        manifest['first_observed_date'] = '2026-03-03'
        self.write_manifest(manifest)
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('mlflow.set_tracking_uri') as set_tracking_uri, \
                patch('mlflow.tracking.MlflowClient') as client_factory:
            status, body = call_demand(request())
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, {'error': 'demand_model_unavailable'})
        set_tracking_uri.assert_not_called()
        client_factory.assert_not_called()

    def test_readiness_requires_and_loads_a_promoted_demand_model(self):
        with patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('analytics_server._load_verified_demand_model') as load_model:
            status, body = call_readiness()
            self.assertEqual(status, '503 Service Unavailable')
            self.assertEqual(body, {'status': 'not_ready'})
            self.write_manifest()
            status, body = call_readiness()
        self.assertEqual(status, '200 OK')
        self.assertEqual(body, {'status': 'ready'})
        load_model.assert_called_once_with(valid_manifest())

    def test_model_loader_rechecks_manifest_after_promotion_lock(self):
        from analytics_server import _load_verified_demand_model
        initial = valid_manifest()
        current = {**initial, 'model_version': 2, 'run_id': 'synthetic-run-2',
                   'model_uri': 'runs:/synthetic-run-2/model'}
        self.write_manifest(current)

        @contextmanager
        def promotion_between_read_and_load(_manifest_path):
            self.write_manifest(current)
            yield

        with patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('analytics_server._model_rollback_lock', promotion_between_read_and_load), \
                patch('mlflow.set_tracking_uri') as set_uri:
            with self.assertRaisesRegex(RuntimeError, 'demand_model_manifest_changed'):
                _load_verified_demand_model(initial)
        set_uri.assert_not_called()

    def test_model_loader_rejects_registry_run_mismatch_before_artifact_load(self):
        from analytics_server import _load_verified_demand_model
        manifest = valid_manifest()
        self.write_manifest(manifest)
        registered = SimpleNamespace(version='1', run_id='different-run',
                                     source='runs:/different-run/model')
        with patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('mlflow.set_tracking_uri'), \
                patch('mlflow.tracking.MlflowClient') as client_factory, \
                patch('mlflow.sklearn.load_model') as load_model:
            client_factory.return_value.get_model_version.return_value = registered
            with self.assertRaisesRegex(RuntimeError, 'demand_model_identity_mismatch'):
                _load_verified_demand_model(manifest)
        load_model.assert_not_called()

    def test_rejects_product_or_history_older_than_model_before_loading(self):
        self.write_manifest()
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('analytics_server._load_verified_demand_model') as load_model:
            wrong_product = call_demand(request(product_key=2))
            old_history = call_demand(request(date_value='2026-04-30',
                                              history_start='2026-04-16',
                                              history_end='2026-04-29'))
        self.assertEqual(wrong_product[0], '422 Unprocessable Entity')
        self.assertEqual(old_history[0], '422 Unprocessable Entity')
        load_model.assert_not_called()

    def test_returns_only_validated_prediction_and_model_identity(self):
        self.write_manifest()

        class Model:
            @staticmethod
            def predict(frame):
                self.assertEqual(list(frame.columns), valid_manifest()['features'])
                self.assertEqual(frame.iloc[0].to_dict(), {
                    'day_index': 120.0, 'day_of_week': 4.0,
                    'lag_1': 13.0, 'lag_7': 7.0, 'weekly_delta': 7.0,
                })
                return [12.5]

        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('analytics_server._load_verified_demand_model', return_value=Model()):
            status, body = call_demand(request())
        self.assertEqual(status, '200 OK')
        self.assertEqual(body, {
            'prediction_units': 12.5, 'product_key': 1, 'target_date': '2026-05-01',
            'model_name': 'DataForgeDailyDemand', 'model_version': 1,
            'feature_version': 'daily-demand-lag-v1',
            'run_id': 'synthetic-run-1',
            'target_definition': 'gross_ordered_units_per_product_utc_day',
        })

    def test_clamps_negative_model_output_and_rejects_nonfinite_output(self):
        self.write_manifest()

        class Model:
            def __init__(self, value):
                self.value = value

            def predict(self, _frame):
                return [self.value]

        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('analytics_server._load_verified_demand_model', return_value=Model(-2.0)):
            status, body = call_demand(request())
        self.assertEqual(status, '200 OK')
        self.assertEqual(body['prediction_units'], 0.0)
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': self.temporary.name}), \
                patch('analytics_server._load_verified_demand_model', return_value=Model(float('nan'))):
            status, body = call_demand(request())
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, {'error': 'demand_model_unavailable'})


if __name__ == '__main__':
    unittest.main()
