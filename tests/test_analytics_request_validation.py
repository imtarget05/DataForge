"""In-process validation checks for the authenticated BI revenue route."""
import base64
import hashlib
import io
import json
import os
import subprocess
import unittest
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import MagicMock, Mock, patch

import analytics_server
from analytics_server import (
    _analytics_query_params,
    _cdc_consumer_lag,
    _decode_analytics_cursor,
    _encode_analytics_cursor,
    _existing_pipeline_decision,
    _pipeline_exception_result,
    _pipeline_limits,
    _pipeline_run,
    _query,
    _watermark_freshness,
    _load_verified_forecast_model,
    _validate_forecast_manifest,
    application,
)

TEST_SNAPSHOT = {'row_count': 12, 'updated_at': '2026-01-31T00:00:00+00:00'}


def call_revenue(query_string: str, path: str = '/v1/analytics/revenue'):
    responses = []

    def start_response(status, headers):
        responses.append((status, dict(headers)))

    environ = {
        'PATH_INFO': path,
        'REQUEST_METHOD': 'GET',
        'QUERY_STRING': query_string,
        'HTTP_AUTHORIZATION': 'Bearer synthetic-test-token',
        'wsgi.input': io.BytesIO(b''),
        'CONTENT_LENGTH': '0',
    }
    body = b''.join(application(environ, start_response))
    return responses[0][0], body


def call_pipeline(body: bytes, *, token: str | None = 'synthetic-test-token',
                  key: str | None = 'synthetic-key', path: str = '/v1/pipeline-runs'):
    responses = []

    def start_response(status, _headers):
        responses.append(status)

    environ = {
        'PATH_INFO': path, 'REQUEST_METHOD': 'POST',
        'wsgi.input': io.BytesIO(body), 'CONTENT_LENGTH': str(len(body)),
    }
    if token is not None:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    if key is not None:
        environ['HTTP_IDEMPOTENCY_KEY'] = key
    response = b''.join(application(environ, start_response))
    return responses[0], response


def call_rollback(payload: dict, *, token: str | None = 'synthetic-admin-token'):
    raw = json.dumps(payload).encode()
    responses = []

    def start_response(status, headers):
        responses.append((status, dict(headers)))

    environ = {
        'PATH_INFO': '/v1/models/DataForgeDailyRevenue/rollback',
        'REQUEST_METHOD': 'POST',
        'wsgi.input': io.BytesIO(raw),
        'CONTENT_LENGTH': str(len(raw)),
    }
    if token is not None:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    body = b''.join(application(environ, start_response))
    return responses[0][0], body


def call_prediction(payload: dict, *, token: str | None = 'synthetic-test-token'):
    raw = json.dumps(payload).encode()
    responses = []

    def start_response(status, _headers):
        responses.append(status)

    environ = {
        'PATH_INFO': '/v1/predict', 'REQUEST_METHOD': 'POST',
        'wsgi.input': io.BytesIO(raw), 'CONTENT_LENGTH': str(len(raw)),
    }
    if token is not None:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    body = b''.join(application(environ, start_response))
    return responses[0], body


class AnalyticsRequestValidationTests(unittest.TestCase):
    def test_forecast_manifest_rejects_unknown_feature_contract(self):
        base = {'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
                'feature_version': 'daily-revenue-lag-v1'}
        _validate_forecast_manifest(base)
        legacy = {**base, 'feature_version': None}
        _validate_forecast_manifest(legacy)
        invalid = (
            {**base, 'feature_version': 'unrecognized-v9'},
            {**base, 'features': ['day_index', 'day_of_week', 'lag_14', 'weekly_delta']},
            None,
        )
        for manifest in invalid:
            with self.subTest(manifest=manifest), \
                    self.assertRaisesRegex(RuntimeError, 'forecast_feature_contract_mismatch'):
                _validate_forecast_manifest(manifest)

    def test_prediction_response_returns_manifest_feature_version(self):
        import tempfile
        from pathlib import Path

        manifest = {
            'last_observed_date': '2026-12-20', 'next_day_index': 30,
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'tracking_uri': 'sqlite:///synthetic.db', 'model_uri': 'models:/synthetic/1',
            'model_version': 1, 'model_name': 'DataForgeDailyRevenue',
            'run_id': 'synthetic-run', 'feature_version': 'daily-revenue-lag-v1',
        }
        class Model:
            @staticmethod
            def predict(frame):
                self.assertEqual(list(frame.columns), manifest['features'])
                return [12345.0]

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'artifacts').mkdir()
            (root / 'artifacts/forecast_model.json').write_text(json.dumps(manifest))
            registered = Mock(version='1', run_id='synthetic-run',
                              source='runs:/synthetic-run/model')
            with patch('analytics_server.TOKEN', 'synthetic-test-token'), \
                    patch.dict(os.environ, {'DATAFORGE_ARTIFACTS_DIR': str(root / 'artifacts')}), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient') as client_factory, \
                    patch('mlflow.sklearn.load_model', return_value=Model()), \
                    patch('analytics_server._record_forecast_observation'):
                client_factory.return_value.get_model_version.return_value = registered
                status, body = call_prediction({
                    'date': '2026-12-21', 'history': list(range(14)),
                })
        self.assertEqual(status, '200 OK')
        response = json.loads(body)
        self.assertEqual(response['feature_version'], 'daily-revenue-lag-v1')
        self.assertEqual(response['prediction_cents'], 12345)

    def test_registered_model_run_mismatch_fails_before_model_load(self):
        manifest = {
            'model_name': 'DataForgeDailyRevenue', 'model_version': 4,
            'run_id': 'manifest-run', 'tracking_uri': 'sqlite:///synthetic.db',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'feature_version': 'daily-revenue-lag-v1',
        }
        registered = Mock(version='4', run_id='different-run',
                          source='runs:/different-run/model')
        with patch('mlflow.set_tracking_uri'), \
                patch('mlflow.tracking.MlflowClient') as client_factory, \
                patch('mlflow.sklearn.load_model') as load_model:
            client_factory.return_value.get_model_version.return_value = registered
            with self.assertRaisesRegex(RuntimeError, 'forecast_model_identity_mismatch'):
                _load_verified_forecast_model(manifest)
        load_model.assert_not_called()

    def test_registered_model_version_mismatch_fails_before_model_load(self):
        manifest = {
            'model_name': 'DataForgeDailyRevenue', 'model_version': 4,
            'run_id': 'manifest-run', 'tracking_uri': 'sqlite:///synthetic.db',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'feature_version': 'daily-revenue-lag-v1',
        }
        registered = Mock(version='5', run_id='manifest-run',
                          source='runs:/manifest-run/model')
        with patch('mlflow.set_tracking_uri'), \
                patch('mlflow.tracking.MlflowClient') as client_factory, \
                patch('mlflow.sklearn.load_model') as load_model:
            client_factory.return_value.get_model_version.return_value = registered
            with self.assertRaisesRegex(RuntimeError, 'forecast_model_identity_mismatch'):
                _load_verified_forecast_model(manifest)
        load_model.assert_not_called()

    def test_rollback_http_returns_committed_result_when_audit_write_failed(self):
        committed = {
            'outcome': 'succeeded', 'from_version': 8, 'to_version': 7,
            'audit_status': 'write_failed',
        }
        with patch.dict(os.environ, {'DATAFORGE_MODEL_ADMIN_TOKEN': 'synthetic-admin-token'}), \
                patch('analytics_server._rollback_forecast_model', return_value=committed) as rollback:
            status, body = call_rollback({'target_version': 7, 'expected_current_version': 8})
        self.assertEqual(status, '200 OK')
        self.assertEqual(json.loads(body), committed)
        rollback.assert_called_once_with('DataForgeDailyRevenue', 7, 8)

    def test_rollback_http_reports_unknown_when_compensation_is_incomplete(self):
        error = analytics_server.ModelRollbackCommitError('unknown', ['alias_restore_failed'])
        with patch.dict(os.environ, {'DATAFORGE_MODEL_ADMIN_TOKEN': 'synthetic-admin-token'}), \
                patch('analytics_server._rollback_forecast_model', side_effect=error):
            status, body = call_rollback({'target_version': 7, 'expected_current_version': 8})
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(json.loads(body), {
            'error': 'model_rollback_state_unknown', 'status': 'unknown',
            'compensation_failures': ['alias_restore_failed'],
        })

    def test_rollback_http_rejects_missing_revision_without_calling_rollback(self):
        with patch.dict(os.environ, {'DATAFORGE_MODEL_ADMIN_TOKEN': 'synthetic-admin-token'}), \
                patch('analytics_server._rollback_forecast_model') as rollback:
            status, body = call_rollback({'target_version': 7})
        self.assertEqual(status, '422 Unprocessable Entity')
        self.assertEqual(json.loads(body), {'error': 'invalid_rollback_request'})
        rollback.assert_not_called()

    def test_rollback_never_falls_back_to_analytics_token(self):
        payload = {'target_version': 7, 'expected_current_version': 8}
        for admin_token in (None, 'analytics-only'):
            settings = {} if admin_token is None else {'DATAFORGE_MODEL_ADMIN_TOKEN': admin_token}
            with self.subTest(admin_token=admin_token), \
                    patch.dict(os.environ, settings, clear=True), \
                    patch('analytics_server.TOKEN', 'analytics-only'), \
                    patch('analytics_server._rollback_forecast_model') as rollback:
                status, body = call_rollback(payload, token='analytics-only')
                self.assertEqual(status, '401 Unauthorized')
                self.assertEqual(json.loads(body), {'error': 'unauthorized'})
                rollback.assert_not_called()
        with patch.dict(os.environ, {
                'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only-token-123',
                'DATAFORGE_MODEL_REVIEWER_TOKENS': json.dumps({
                    'reviewer@example.test': 'reviewer-secret-12345'})}, clear=True), \
                patch('analytics_server.TOKEN', 'analytics-only'), \
                patch('analytics_server._rollback_forecast_model') as rollback:
            status, body = call_rollback(payload, token='reviewer-secret-12345')
            self.assertEqual(status, '401 Unauthorized')
            self.assertEqual(json.loads(body), {'error': 'unauthorized'})
            rollback.assert_not_called()

    def test_watermark_freshness_marks_future_and_invalid_values_stale(self):
        now = datetime(2026, 12, 22, 12, tzinfo=UTC)
        self.assertEqual(_watermark_freshness(None, now),
                         {'status': 'unknown', 'stale': True, 'lag_seconds': None})
        self.assertEqual(_watermark_freshness(datetime(2026, 12, 22, 11), now),
                         {'status': 'invalid', 'stale': True, 'lag_seconds': None})
        self.assertEqual(_watermark_freshness(now + timedelta(seconds=1), now),
                         {'status': 'future', 'stale': True, 'lag_seconds': 0})
        self.assertEqual(_watermark_freshness(now - timedelta(seconds=42), now),
                         {'status': 'available', 'stale': False, 'lag_seconds': 42})

    def test_readiness_requires_configuration_database_and_required_tables(self):
        with patch('analytics_server.TOKEN', ''), \
                patch('analytics_server.DATABASE_URL', ''), \
                patch('analytics_server.psycopg2.connect') as connect:
            status, body = call_revenue('', '/readyz')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, b'{"status":"not_ready"}')
        connect.assert_not_called()

        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ('gold_daily_revenue', 'data_pipeline_runs')
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch('analytics_server.DATABASE_URL', 'synthetic-postgres'), \
                patch('analytics_server.psycopg2.connect', return_value=connection) as connect:
            status, body = call_revenue('', '/readyz')
        self.assertEqual(status, '200 OK')
        self.assertEqual(body, b'{"status":"ready"}')
        connect.assert_called_once_with('synthetic-postgres')
        self.assertIn('to_regclass', cursor.execute.call_args_list[0].args[0])
        self.assertEqual(cursor.execute.call_count, 3)
        self.assertIn('FROM public.gold_daily_revenue LIMIT 0', cursor.execute.call_args_list[1].args[0])
        self.assertIn('FROM public.data_pipeline_runs LIMIT 0', cursor.execute.call_args_list[2].args[0])

    def test_readiness_fails_closed_for_missing_tables_or_database_error(self):
        for dependencies, connect_error in ((('gold_daily_revenue', None), None),
                                            (None, OSError('synthetic database error'))):
            connection = MagicMock()
            cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
            cursor.fetchone.return_value = dependencies
            with self.subTest(dependencies=dependencies, connect_error=bool(connect_error)), \
                    patch('analytics_server.TOKEN', 'synthetic-token'), \
                    patch('analytics_server.DATABASE_URL', 'synthetic-postgres'), \
                    patch('analytics_server.psycopg2.connect',
                          side_effect=connect_error if connect_error else None,
                          return_value=connection):
                status, body = call_revenue('', '/readyz')
            self.assertEqual(status, '503 Service Unavailable')
            self.assertEqual(body, b'{"status":"not_ready"}')
            if dependencies is not None:
                self.assertEqual(cursor.execute.call_count, 1)

    def test_readiness_fails_closed_for_invalid_analytics_query_timeout(self):
        with patch.dict(os.environ, {'DATAFORGE_ANALYTICS_QUERY_TIMEOUT_MS': '0'}), \
                patch.object(analytics_server, 'TOKEN', 'synthetic-token'), \
                patch.object(analytics_server, 'DATABASE_URL', 'synthetic-postgres'), \
                patch.object(analytics_server.psycopg2, 'connect') as connect:
            status, body = call_revenue('', '/readyz')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, b'{"status":"not_ready"}')
        connect.assert_not_called()

    def test_request_id_is_validated_or_generated_and_returned_on_response(self):
        for supplied, expected in (('trace-abc_123:part.1', 'trace-abc_123:part.1'),
                                   ('bad value\nforged:header', 'generated')):
            responses = []

            def start_response(status, headers):
                responses.append((status, dict(headers)))

            environ = {'PATH_INFO': '/health', 'REQUEST_METHOD': 'GET',
                       'HTTP_X_REQUEST_ID': supplied}
            with patch('analytics_server.uuid.uuid4', return_value='generated-id'):
                body = b''.join(application(environ, start_response))
            self.assertEqual(body, b'{"status":"ok"}')
            self.assertEqual(responses[0][0], '200 OK')
            request_id = responses[0][1]['X-Request-ID']
            self.assertEqual(environ['dataforge.request_id'], request_id)
            if expected == 'generated':
                self.assertEqual(request_id, 'generated-id')
            else:
                self.assertEqual(request_id, expected)

    def test_healthz_liveness_alias_does_not_require_database(self):
        responses = []

        def start_response(status, _headers):
            responses.append(status)

        with patch('analytics_server.psycopg2.connect') as connect:
            body = b''.join(application({'PATH_INFO': '/healthz', 'REQUEST_METHOD': 'GET'},
                                        start_response))
        self.assertEqual(responses, ['200 OK'])
        self.assertEqual(body, b'{"status":"ok"}')
        connect.assert_not_called()

    def test_freshness_route_returns_watermark_lag_and_staleness(self):
        now = datetime.now(timezone.utc)
        watermark = (now - timedelta(seconds=42)).isoformat()
        freshness = {'latest_updated_at': watermark, 'stale': False,
                     'watermark_status': 'available', 'lag_seconds': 42,
                     'cdc': {'state': 'available', 'backlog_records': 2}}
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query', return_value=([], freshness, {})) as query:
            status, body = call_revenue('dataset=gold_daily_revenue&currency_code=usd',
                                        '/v1/analytics/freshness')
        self.assertEqual(status, '200 OK')
        query.assert_called_once_with(None, None, 'USD', limit=1)
        result = json.loads(body)
        self.assertEqual(result['dataset'], 'gold_daily_revenue')
        self.assertEqual(result['currency'], 'USD')
        self.assertEqual(result['watermark'], watermark)
        self.assertEqual(result['watermark_status'], 'available')
        self.assertGreaterEqual(result['lag_seconds'], 41)
        self.assertLessEqual(result['lag_seconds'], 43)
        self.assertFalse(result['stale'])
        self.assertEqual(result['cdc'], freshness['cdc'])

    def test_freshness_route_rejects_unauthorized_and_unknown_dataset_before_query(self):
        with patch('analytics_server._authorized', return_value=False), \
             patch('analytics_server._query') as query:
            status, body = call_revenue('', '/v1/analytics/freshness')
        self.assertEqual(status, '401 Unauthorized')
        self.assertEqual(body, b'{"error":"unauthorized"}')
        query.assert_not_called()
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query') as query:
            status, body = call_revenue('dataset=unknown', '/v1/analytics/freshness')
        self.assertEqual(status, '404 Not Found')
        self.assertEqual(body, b'{"error":"dataset_not_found"}')
        query.assert_not_called()

    def test_freshness_route_rejects_duplicate_filters_before_query(self):
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query') as query:
            status, body = call_revenue('currency_code=USD&currency_code=EUR',
                                        '/v1/analytics/freshness')
        self.assertEqual(status, '400 Bad Request')
        self.assertEqual(body, b'{"error":"duplicate_query_parameter"}')
        query.assert_not_called()

    def test_freshness_route_marks_empty_gold_as_unknown_watermark_and_stale(self):
        freshness = {'latest_updated_at': None, 'stale': True,
                     'watermark_status': 'unknown', 'lag_seconds': None,
                     'cdc': {'state': 'unavailable', 'backlog_records': None}}
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query', return_value=([], freshness, {})):
            status, body = call_revenue('', '/v1/analytics/freshness')
        self.assertEqual(status, '200 OK')
        result = json.loads(body)
        self.assertIsNone(result['watermark'])
        self.assertIsNone(result['lag_seconds'])
        self.assertTrue(result['stale'])
        self.assertEqual(result['watermark_status'], 'unknown')

    def test_freshness_route_sanitizes_storage_failure(self):
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query', side_effect=OSError('synthetic secret')):
            status, body = call_revenue('', '/v1/analytics/freshness')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, b'{"error":"analytics_unavailable"}')
        self.assertNotIn(b'synthetic secret', body)

    def test_revenue_route_sanitizes_database_timeout_as_service_unavailable(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        executed = []

        def execute(sql, parameters=None):
            executed.append((sql, parameters))
            if "set_config('statement_timeout', %s, true)" in sql:
                return None
            raise analytics_server.psycopg2.errors.QueryCanceled(
                'canceling statement due to statement timeout; synthetic detail')

        cursor.execute.side_effect = execute
        with patch('analytics_server._authorized', return_value=True), \
                patch.object(analytics_server, 'DATABASE_URL', 'synthetic-postgres'), \
                patch.object(analytics_server.psycopg2, 'connect', return_value=connection):
            status, body = call_revenue('currency_code=EUR')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, b'{"error":"analytics_unavailable"}')
        self.assertNotIn(b'synthetic detail', body)
        connection.__enter__.return_value.set_session.assert_called_once_with(
            isolation_level='REPEATABLE READ', readonly=True)
        self.assertEqual(len(executed), 2)
        self.assertIn('statement_timeout', executed[0][0])
        self.assertEqual(executed[0][1], ('5000ms',))

    def test_analytics_routes_reject_unknown_and_oversized_query_before_database(self):
        for path, query_string in (
                ('/v1/analytics/revenue', 'unexpected=1'),
                ('/v1/analytics/revenue', 'group_by=region'),
                ('/v1/analytics/revenue', 'scope=tenant-a'),
                ('/v1/analytics/revenue', 'tenant_id=tenant-a'),
                ('/v1/analytics/freshness', 'unexpected=1'),
                ('/v1/analytics/revenue', 'x=' + 'a' * 2047),
                ('/v1/analytics/freshness', 'x=' + 'a' * 2047)):
            with self.subTest(path=path, size=len(query_string)), \
                    patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._query') as query:
                status, body = call_revenue(query_string, path)
            self.assertEqual(status, '400 Bad Request')
            self.assertEqual(body, b'{"error":"invalid_query"}')
            query.assert_not_called()

    def test_pipeline_runner_failures_have_safe_bounded_categories(self):
        self.assertEqual(_pipeline_exception_result(subprocess.TimeoutExpired('mage', 1)),
                         (124, 'timeout'))
        self.assertEqual(_pipeline_exception_result(FileNotFoundError()),
                         (127, 'executable_not_found'))
        self.assertEqual(_pipeline_exception_result(PermissionError()),
                         (126, 'executable_not_runnable'))
        self.assertEqual(_pipeline_exception_result(OSError()), (125, 'execution_error'))

    def test_pipeline_run_rejects_missing_or_non_object_payload_before_database_access(self):
        for payload in ({}, [], None, {'unexpected': 'field'}):
            with self.subTest(payload=payload), \
                    patch('analytics_server.DATABASE_URL', ''), \
                    patch('analytics_server.psycopg2.connect') as connect:
                status, result = _pipeline_run(payload, 'synthetic-key')
            self.assertEqual(status, 422)
            self.assertEqual(result, {'error': 'unsupported_pipeline_request'})
            connect.assert_not_called()
        with patch('analytics_server.DATABASE_URL', ''), \
                patch('analytics_server.psycopg2.connect') as connect:
            status, result = _pipeline_run({'pipeline_name': 'cdc_revenue_mart'}, 'synthetic-key')
        self.assertEqual(status, 422)
        self.assertEqual(result, {'error': 'replay_window_required'})
        connect.assert_not_called()

    def test_pipeline_http_boundary_rejects_auth_key_json_and_payload_before_database(self):
        cases = (
            (b'{"pipeline_name":"transport_revenue"}', None, 'synthetic-key', '401 Unauthorized',
             {'error': 'unauthorized'}),
            (b'{"pipeline_name":"transport_revenue"}', 'synthetic-test-token', None, '400 Bad Request',
             {'error': 'invalid_request'}),
            (b'{not json', 'synthetic-test-token', 'synthetic-key', '400 Bad Request',
             {'error': 'invalid_request'}),
            (b'{}', 'synthetic-test-token', 'synthetic-key', '422 Unprocessable Entity',
             {'error': 'unsupported_pipeline_request'}),
            (b'{"pipeline_name":"transport_revenue","extra":true}',
             'synthetic-test-token', 'synthetic-key', '422 Unprocessable Entity',
             {'error': 'unsupported_pipeline_request'}),
        )
        for body, token, key, expected_status, expected_body in cases:
            with self.subTest(body=body, token=token, key=key), \
                    patch('analytics_server.TOKEN', 'synthetic-test-token'), \
                    patch('analytics_server.DATABASE_URL', ''), \
                    patch('analytics_server.psycopg2.connect') as connect, \
                    patch('analytics_server.subprocess.run') as run:
                status, response = call_pipeline(body, token=token, key=key)
            self.assertEqual(status, expected_status)
            self.assertEqual(json.loads(response), expected_body)
            connect.assert_not_called()
            run.assert_not_called()

    def test_pipeline_http_rejects_ambiguous_or_nonvisible_idempotency_keys(self):
        body = b'{"pipeline_name":"transport_revenue"}'
        for key in ('', ' key ', 'key\nforged', 'key\x00suffix', 'é' * 2, 'k' * 201):
            with self.subTest(key=repr(key)), \
                    patch('analytics_server.TOKEN', 'synthetic-test-token'), \
                    patch('analytics_server.DATABASE_URL', ''), \
                    patch('analytics_server.psycopg2.connect') as connect, \
                    patch('analytics_server.subprocess.run') as run:
                status, response = call_pipeline(body, key=key)
            self.assertEqual(status, '400 Bad Request')
            self.assertEqual(json.loads(response), {'error': 'invalid_request'})
            connect.assert_not_called()
            run.assert_not_called()

    def test_pipeline_http_keeps_unbounded_cdc_out_of_pipeline_runs(self):
        body = (b'{"pipeline_name":"cdc_revenue_mart",'
                b'"replay_window":{"start_date":"2026-01-01","end_date":"2026-01-31"}}')
        with patch('analytics_server.TOKEN', 'synthetic-test-token'), \
                patch('analytics_server.DATABASE_URL', ''), \
                patch('analytics_server.psycopg2.connect') as connect, \
                patch('analytics_server.subprocess.run') as run:
            status, response = call_pipeline(body)
        self.assertEqual(status, '422 Unprocessable Entity')
        self.assertEqual(json.loads(response), {'error': 'unsupported_pipeline_request'})
        connect.assert_not_called()
        run.assert_not_called()

        with patch('analytics_server.TOKEN', 'synthetic-test-token'), \
                patch('analytics_server.DATABASE_URL', ''), \
                patch('analytics_server.psycopg2.connect') as connect, \
                patch('analytics_server.subprocess.run') as run:
            status, response = call_pipeline(b'{"pipeline_name":"cdc_revenue_mart"}',
                                             path='/v1/replays')
        self.assertEqual(status, '422 Unprocessable Entity')
        self.assertEqual(json.loads(response),
                         {'error': 'only cdc_revenue_mart replay is supported'})
        connect.assert_not_called()
        run.assert_not_called()

    def test_replay_http_routes_bounded_request_with_separate_idempotency_scope(self):
        payload = {'pipeline_name': 'cdc_revenue_mart', 'replay_window': {
            'start_date': '2026-12-20', 'end_date': '2026-12-21'}}
        with patch('analytics_server.TOKEN', 'synthetic-test-token'), \
                patch('analytics_server._pipeline_run', return_value=(201, {
                    'run_id': 'synthetic-run', 'pipeline_name': 'cdc_revenue_mart',
                    'status': 'succeeded'})) as pipeline_run:
            status, response = call_pipeline(
                json.dumps(payload).encode(), path='/v1/replays')
        self.assertEqual(status, '201 Created')
        self.assertEqual(json.loads(response)['run_id'], 'synthetic-run')
        pipeline_run.assert_called_once_with(payload, 'replay:synthetic-key')

    def test_pipeline_timeout_is_persisted_without_subprocess_output(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = {'run_id': 'synthetic-run-id'}
        with patch('analytics_server.DATABASE_URL', 'postgresql://synthetic-unused'), \
                patch('analytics_server.psycopg2.connect', return_value=connection), \
                patch('analytics_server.subprocess.run',
                      side_effect=subprocess.TimeoutExpired('mage', 1, output='synthetic secret')) as run:
            status, result = _pipeline_run({'pipeline_name': 'transport_revenue'}, 'synthetic-key')
        self.assertEqual(status, 502)
        self.assertEqual(result['failure_kind'], 'timeout')
        self.assertEqual(result['exit_code'], 124)
        update = next(call for call in cursor.execute.call_args_list
                      if 'SET status=%s,finished_at=now(),exit_code=%s,failure_kind=%s' in call.args[0])
        self.assertEqual(update.args[1][2], 'timeout')
        self.assertNotIn('synthetic secret', repr(result))
        self.assertEqual(run.call_args.kwargs['stdout'], subprocess.DEVNULL)
        self.assertEqual(run.call_args.kwargs['stderr'], subprocess.DEVNULL)
        self.assertNotIn('capture_output', run.call_args.kwargs)
        self.assertFalse(any('ALTER TABLE' in call.args[0]
                             for call in cursor.execute.call_args_list))
        self.assertFalse(any('CREATE TABLE' in call.args[0]
                             for call in cursor.execute.call_args_list))

    def test_unexpected_runner_exception_is_terminal_and_sanitized(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = {'run_id': 'synthetic-run-id'}
        with patch('analytics_server.DATABASE_URL', 'postgresql://synthetic-unused'), \
                patch('analytics_server.psycopg2.connect', return_value=connection), \
                patch('analytics_server.subprocess.run',
                      side_effect=RuntimeError('synthetic process detail')):
            status, result = _pipeline_run({'pipeline_name': 'transport_revenue'}, 'synthetic-key')
        self.assertEqual(status, 502)
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['exit_code'], 125)
        self.assertEqual(result['failure_kind'], 'execution_error')
        terminal_update = [call for call in cursor.execute.call_args_list
                           if 'SET status=%s,finished_at=now(),exit_code=%s,failure_kind=%s' in call.args[0]]
        self.assertEqual(len(terminal_update), 1)
        self.assertEqual(terminal_update[0].args[1][:3], ('failed', 125, 'execution_error'))
        self.assertNotIn('synthetic process detail', repr(result))

    def test_idempotency_replay_decisions_cover_conflict_owner_terminal_and_lease(self):
        now = datetime(2026, 12, 22, tzinfo=timezone.utc)
        existing = {
            'run_id': 'synthetic-run-id', 'status': 'running', 'request_hash': 'hash-a',
            'pipeline_name': 'cdc_revenue_mart', 'requested_by_hash': 'caller-a',
            'started_at': now - timedelta(seconds=30),
            'finished_at': None, 'exit_code': None,
        }
        self.assertEqual(_existing_pipeline_decision(existing, 'hash-a', 'caller-b', 900, now),
                         (404, {'error': 'pipeline_run_not_found'}))
        self.assertEqual(_existing_pipeline_decision(existing, 'hash-b', 'caller-a', 900, now),
                         (409, {'error': 'idempotency_key_payload_conflict'}))
        self.assertEqual(_existing_pipeline_decision(existing, 'hash-a', 'caller-a', 900, now),
                         (202, {'run_id': 'synthetic-run-id',
                                'pipeline_name': 'cdc_revenue_mart', 'status': 'running'}))
        expired = {**existing, 'started_at': now - timedelta(seconds=900)}
        self.assertIsNone(_existing_pipeline_decision(expired, 'hash-a', 'caller-a', 900, now))
        terminal = {**existing, 'status': 'failed', 'exit_code': 124, 'failure_kind': 'timeout'}
        status, result = _existing_pipeline_decision(terminal, 'hash-a', 'caller-a', 900, now)
        self.assertEqual(status, 200)
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['failure_kind'], 'timeout')
        self.assertEqual(set(result), {'run_id', 'pipeline_name', 'status', 'started_at',
                                        'finished_at', 'exit_code', 'failure_kind'})
        self.assertNotIn('request_hash', result)
        self.assertNotIn('requested_by_hash', result)

    def test_existing_pipeline_lease_uses_locked_database_clock(self):
        database_now = datetime(2026, 12, 22, 12, tzinfo=UTC)
        existing = {
            'run_id': 'synthetic-run-id', 'status': 'running', 'request_hash': 'hash-a',
            'pipeline_name': 'transport_revenue', 'requested_by_hash': 'caller-a',
            'started_at': database_now - timedelta(seconds=30),
            'finished_at': None, 'exit_code': None, 'failure_kind': None,
            'database_now': database_now,
        }
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [None, existing]
        decision_result = (202, {'run_id': 'synthetic-run-id',
                                 'pipeline_name': 'transport_revenue', 'status': 'running'})
        with patch.object(analytics_server, 'DATABASE_URL', 'synthetic-postgres'), \
                patch('analytics_server.environ_token', return_value='synthetic-token'), \
                patch('analytics_server.psycopg2.connect', return_value=connection), \
                patch('analytics_server._existing_pipeline_decision',
                      return_value=decision_result) as decide, \
                patch('analytics_server.subprocess.run') as run:
            status, result = _pipeline_run(
                {'pipeline_name': 'transport_revenue'}, 'synthetic-key')

        self.assertEqual((status, result), decision_result)
        select = next(call.args[0] for call in cursor.execute.call_args_list
                      if 'FOR UPDATE' in call.args[0])
        self.assertIn('clock_timestamp() AS database_now', select)
        self.assertEqual(decide.call_args.kwargs['now'], database_now)
        run.assert_not_called()

    def test_pipeline_lease_must_outlive_configured_timeout(self):
        with patch.dict(os.environ, {'DATAFORGE_PIPELINE_TIMEOUT_SECONDS': '600',
                                       'DATAFORGE_PIPELINE_LEASE_SECONDS': '900'}):
            timeout, lease = _pipeline_limits()
        self.assertEqual((timeout, lease), (600, 900))
        with patch.dict(os.environ, {'DATAFORGE_PIPELINE_TIMEOUT_SECONDS': '600',
                                     'DATAFORGE_PIPELINE_LEASE_SECONDS': '600'}):
            with self.assertRaisesRegex(RuntimeError, 'pipeline_lease_must_exceed_timeout'):
                _pipeline_limits()

    def test_pipeline_limits_reject_nonpositive_or_invalid_values(self):
        for values in ({'DATAFORGE_PIPELINE_TIMEOUT_SECONDS': '0'},
                       {'DATAFORGE_PIPELINE_LEASE_SECONDS': '-1'},
                       {'DATAFORGE_PIPELINE_TIMEOUT_SECONDS': 'invalid'}):
            with self.subTest(values=values), patch.dict(os.environ, values):
                with self.assertRaisesRegex(RuntimeError, 'invalid_pipeline_limits'):
                    _pipeline_limits()

    def test_replay_window_rejects_noncanonical_iso_dates_before_database_access(self):
        payload = {'pipeline_name': 'cdc_revenue_mart',
                   'replay_window': {'start_date': '2026-W52-2', 'end_date': '2026-12-23'}}
        with patch('analytics_server.DATABASE_URL', 'synthetic-unused'):
            status, body = _pipeline_run(payload, 'synthetic-key')
        self.assertEqual(status, 422)
        self.assertEqual(body, {'error': 'invalid_replay_window'})

    def test_replay_window_counts_inclusive_calendar_days_before_database_access(self):
        payload = {'pipeline_name': 'cdc_revenue_mart',
                   'replay_window': {'start_date': '2024-01-01', 'end_date': '2025-01-01'}}
        with patch('analytics_server.DATABASE_URL', 'synthetic-unused'), \
                patch('analytics_server.psycopg2.connect') as connect:
            status, body = _pipeline_run(payload, 'synthetic-key')
        self.assertEqual(status, 422)
        self.assertEqual(body, {'error': 'replay_window_out_of_bounds'})
        connect.assert_not_called()

    def test_cdc_lag_closes_admin_client_when_consumer_construction_fails(self):
        admin = Mock()
        with patch('kafka.KafkaAdminClient', return_value=admin), \
                patch('kafka.KafkaConsumer', side_effect=OSError('synthetic unavailable')):
            result = _cdc_consumer_lag()
        self.assertEqual(result['state'], 'unavailable')
        admin.close.assert_called_once_with()

    def test_unauthorized_request_is_rejected_before_query(self):
        with patch('analytics_server._authorized', return_value=False), \
             patch('analytics_server._query') as query:
            status, body = call_revenue('start=2026-01-01')
        self.assertEqual(status, '401 Unauthorized')
        self.assertEqual(body, b'{"error":"unauthorized"}')
        query.assert_not_called()

    def test_non_calendar_iso_date_is_rejected_before_query(self):
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query') as query:
            status, body = call_revenue('start=2026-W01-1')
        self.assertEqual(status, '400 Bad Request')
        self.assertEqual(body, b'{"error":"invalid_date"}')
        query.assert_not_called()

    def test_canonical_date_range_reaches_query_without_server(self):
        freshness = {'currency_code': 'USD', 'latest_updated_at': '2026-01-03T12:00:00+00:00'}
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query',
                   return_value=([], freshness, {'limit': 100, 'has_more': False,
                                                  'next_cursor': None})) as query:
            status, body = call_revenue('start=2026-01-01&end=2026-01-02')
        self.assertEqual(status, '200 OK')
        query.assert_called_once_with('2026-01-01', '2026-01-02', 'USD', 100, None, None)
        payload = json.loads(body)
        self.assertEqual(payload['as_of'], freshness['latest_updated_at'])
        self.assertEqual(payload['currency'], 'USD')
        self.assertEqual(payload['freshness'], freshness)

    def test_v2_from_to_date_range_aliases_reach_query_without_server(self):
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query',
                   return_value=([], {'currency_code': 'USD'}, {'limit': 100, 'has_more': False,
                                                                'next_cursor': None})) as query:
            status, _ = call_revenue('from=2026-01-01&to=2026-01-02')
        self.assertEqual(status, '200 OK')
        query.assert_called_once_with('2026-01-01', '2026-01-02', 'USD', 100, None, None)

    def test_date_aliases_reject_ambiguous_duplicate_bounds(self):
        for query_string in ('start=2026-01-01&from=2026-01-01',
                             'end=2026-01-02&to=2026-01-02'):
            with self.subTest(query_string=query_string), \
                    patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._query') as query:
                status, body = call_revenue(query_string)
            self.assertEqual(status, '400 Bad Request')
            self.assertEqual(body, b'{"error":"duplicate_query_parameter"}')
            query.assert_not_called()

    def test_lowercase_currency_is_normalized_for_query(self):
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query',
                   return_value=([], {'currency_code': 'EUR'}, {'limit': 100, 'has_more': False,
                                                                'next_cursor': None})) as query:
            status, _ = call_revenue('currency_code=eur')
        self.assertEqual(status, '200 OK')
        query.assert_called_once_with(None, None, 'EUR', 100, None, None)

    def test_revenue_limit_is_bounded_and_parameterized(self):
        for query_string, expected in (('limit=1', 1), ('limit=100', 100)):
            with self.subTest(query_string=query_string):
                self.assertEqual(_analytics_query_params(query_string)[4], expected)
        for query_string in ('limit=0', 'limit=101', 'limit=-1', 'limit=1.5', 'limit='):
            with self.subTest(query_string=query_string):
                with self.assertRaisesRegex(ValueError, 'invalid_analytics_limit'):
                    _analytics_query_params(query_string)
        with self.assertRaisesRegex(ValueError, 'analytics_query_too_large'):
            _analytics_query_params('limit=' + '9' * 5000)
        self.assertEqual(_analytics_query_params('start=&end=&limit=1')[:2], (None, None))

    def test_cursor_is_signed_and_bound_to_dataset_and_filters(self):
        with patch.object(analytics_server, 'TOKEN', 'synthetic-cursor-secret'):
            cursor = _encode_analytics_cursor(
                dataset_id='gold_daily_revenue', start='2026-01-01', end='2026-01-31',
                currency_code='USD', after_date='2026-01-10', snapshot=TEST_SNAPSHOT)
            self.assertEqual(_decode_analytics_cursor(
                cursor, dataset_id='gold_daily_revenue', start='2026-01-01',
                end='2026-01-31', currency_code='USD'), ('2026-01-10', TEST_SNAPSHOT))
            with self.assertRaisesRegex(ValueError, 'invalid_cursor'):
                _decode_analytics_cursor(
                    cursor, dataset_id='gold_daily_revenue', start='2026-01-01',
                    end='2026-01-31', currency_code='EUR')
            tampered = cursor[:-1] + ('A' if cursor[-1] != 'A' else 'B')
            with self.assertRaisesRegex(ValueError, 'invalid_cursor'):
                _decode_analytics_cursor(
                    tampered, dataset_id='gold_daily_revenue', start='2026-01-01',
                    end='2026-01-31', currency_code='USD')

    def test_cursor_decoder_handles_delimiter_bytes_inside_hmac_signature(self):
        after_date = '2026-01-10'
        for key_index in range(1000):
            key = f'synthetic-cursor-secret-{key_index}'
            with patch.object(analytics_server, 'TOKEN', key):
                cursor = _encode_analytics_cursor(
                    dataset_id='gold_daily_revenue', start=None, end=None,
                    currency_code='USD', after_date=after_date, snapshot=TEST_SNAPSHOT)
                raw = base64.urlsafe_b64decode(cursor + '=' * (-len(cursor) % 4))
                signature = raw[-hashlib.sha256().digest_size:]
                if b'.' in signature:
                    decoded = _decode_analytics_cursor(
                        cursor, dataset_id='gold_daily_revenue', start=None,
                        end=None, currency_code='USD')
                    self.assertEqual(decoded, (after_date, TEST_SNAPSHOT))
                    break
        else:
            self.fail('synthetic HMAC signature did not contain the cursor delimiter')

    def test_revenue_route_passes_scoped_cursor_to_query(self):
        with patch.object(analytics_server, 'TOKEN', 'synthetic-cursor-secret'):
            cursor = _encode_analytics_cursor(
                dataset_id='gold_daily_revenue', start='2026-01-01', end=None,
                currency_code='USD', after_date='2026-01-03', snapshot=TEST_SNAPSHOT)
            with patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._query',
                          return_value=([], {'currency_code': 'USD'},
                                        {'limit': 20, 'has_more': False, 'next_cursor': None,
                                         'snapshot': TEST_SNAPSHOT})) as query:
                status, body = call_revenue(f'dataset=gold_daily_revenue&start=2026-01-01&limit=20&cursor={cursor}')
            self.assertEqual(status, '200 OK')
            self.assertEqual(query.call_args.args,
                             ('2026-01-01', None, 'USD', 20, '2026-01-03', TEST_SNAPSHOT))
            self.assertEqual(json.loads(body)['page']['limit'], 20)

    def test_cursor_scope_mismatch_is_rejected_before_query(self):
        with patch.object(analytics_server, 'TOKEN', 'synthetic-cursor-secret'):
            cursor = _encode_analytics_cursor(
                dataset_id='gold_daily_revenue', start=None, end=None,
                currency_code='USD', after_date='2026-01-03', snapshot=TEST_SNAPSHOT)
            with patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._query') as query:
                status, body = call_revenue(f'currency_code=EUR&cursor={cursor}')
        self.assertEqual(status, '400 Bad Request')
        self.assertEqual(body, b'{"error":"invalid_cursor"}')
        query.assert_not_called()

    def test_page_route_returns_conflict_when_gold_snapshot_changed(self):
        with patch.object(analytics_server, 'TOKEN', 'synthetic-cursor-secret'):
            cursor = _encode_analytics_cursor(
                dataset_id='gold_daily_revenue', start=None, end=None,
                currency_code='USD', after_date='2026-01-03', snapshot=TEST_SNAPSHOT)
            with patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._query',
                          side_effect=ValueError('analytics_snapshot_changed')) as query:
                status, body = call_revenue(f'cursor={cursor}')
        self.assertEqual(status, '409 Conflict')
        self.assertEqual(json.loads(body), {
            'error': 'analytics_snapshot_changed', 'restart': True,
        })
        self.assertEqual(query.call_args.args[-1], TEST_SNAPSHOT)

    def test_revenue_query_uses_bound_keyset_cursor_and_emits_next_page(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [
            {'event_date': datetime(2026, 1, day).date(), 'currency_code': 'USD',
             'revenue_cents': 100, 'paid_bookings': 1, 'cancelled_bookings': 0,
             'source_events': 1, 'updated_at': datetime(2026, 1, day, tzinfo=timezone.utc)}
            for day in (2, 3, 4)
        ]
        cursor.fetchone.return_value = {'row_count': 4,
                                        'updated_at': datetime(2026, 1, 4, tzinfo=timezone.utc)}
        with patch.dict(os.environ, {'DATAFORGE_ANALYTICS_QUERY_TIMEOUT_MS': '2500'}), \
                patch.object(analytics_server, 'TOKEN', 'synthetic-cursor-secret'), \
                patch.object(analytics_server, 'DATABASE_URL', 'synthetic-postgres'), \
                patch.object(analytics_server.psycopg2, 'connect', return_value=connection), \
                patch.object(analytics_server, '_cdc_consumer_lag',
                             return_value={'state': 'available', 'backlog_records': 0}) as cdc_lag:
            rows, freshness, page = _query('2026-01-01', '2026-01-31', 'USD', 2, '2026-01-01')
        timeout_sql, timeout_params = cursor.execute.call_args_list[0].args
        self.assertIn("set_config('statement_timeout', %s, true)", timeout_sql)
        self.assertEqual(timeout_params, ('2500ms',))
        sql, parameters = cursor.execute.call_args_list[1].args
        self.assertIn('event_date > %s::date', sql)
        self.assertIn('LIMIT %s', sql)
        self.assertEqual(parameters, ('USD', '2026-01-01', '2026-01-01',
                                      '2026-01-31', '2026-01-31', '2026-01-01',
                                      '2026-01-01', 3))
        marker_sql, marker_parameters = cursor.execute.call_args_list[2].args
        self.assertIn('count(*) AS row_count', marker_sql)
        self.assertEqual(marker_parameters, ('USD', '2026-01-01', '2026-01-01',
                                             '2026-01-31', '2026-01-31'))
        self.assertEqual([row['event_date'] for row in rows], ['2026-01-02', '2026-01-03'])
        self.assertEqual(freshness['currency_code'], 'USD')
        self.assertTrue(page['has_more'])
        self.assertEqual(page['limit'], 2)
        self.assertEqual(page['snapshot'], {'row_count': 4,
                                            'updated_at': '2026-01-04T00:00:00+00:00'})
        connection.__enter__.return_value.set_session.assert_called_once_with(
            isolation_level='REPEATABLE READ', readonly=True)
        cdc_lag.assert_not_called()
        with patch.object(analytics_server, 'TOKEN', 'synthetic-cursor-secret'):
            self.assertEqual(_decode_analytics_cursor(
                page['next_cursor'], dataset_id='gold_daily_revenue', start='2026-01-01',
                end='2026-01-31', currency_code='USD'),
                ('2026-01-03', page['snapshot']))

    def test_freshness_watermark_scope_is_bound_to_selected_currency(self):
        for currency in ('USD', 'EUR'):
            with self.subTest(currency=currency):
                connection = MagicMock()
                cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
                cursor.fetchall.return_value = []
                cursor.fetchone.return_value = {'row_count': 1,
                                                'updated_at': datetime(2026, 1, 3,
                                                                       tzinfo=timezone.utc)}
                with patch.object(analytics_server, 'DATABASE_URL', 'synthetic-postgres'), \
                        patch.object(analytics_server.psycopg2, 'connect', return_value=connection), \
                        patch.object(analytics_server, '_cdc_consumer_lag', return_value={
                            'state': 'unknown', 'backlog_records': None}):
                    _, freshness, _ = _query(None, None, currency, limit=1)
                timeout_query, timeout_params = cursor.execute.call_args_list[0].args
                self.assertIn('statement_timeout', timeout_query)
                self.assertEqual(timeout_params, ('5000ms',))
                query, query_params = cursor.execute.call_args_list[1].args
                marker_query, marker_params = cursor.execute.call_args_list[2].args
                self.assertIn('WHERE currency_code=%s', query)
                self.assertIn('WHERE currency_code=%s', marker_query)
                self.assertEqual(query_params[0], currency)
                self.assertEqual(marker_params[0], currency)
                self.assertEqual(freshness['currency_code'], currency)

    def test_invalid_analytics_query_timeout_fails_before_database_access(self):
        for value in ('0', '60001', 'invalid', '１２'):
            with self.subTest(value=value), \
                    patch.dict(os.environ, {'DATAFORGE_ANALYTICS_QUERY_TIMEOUT_MS': value}), \
                    patch.object(analytics_server, 'DATABASE_URL', 'synthetic-postgres'), \
                    patch.object(analytics_server.psycopg2, 'connect') as connect, \
                    self.assertRaisesRegex(RuntimeError, 'invalid_analytics_query_timeout'):
                _query(None, None)
            connect.assert_not_called()

    def test_insert_update_and_delete_between_pages_reject_old_snapshot_cursor(self):
        changed_markers = (
            ('insert', {'row_count': 13, 'updated_at': datetime(2026, 2, 1, tzinfo=timezone.utc)}),
            ('update', {'row_count': 12, 'updated_at': datetime(2026, 2, 1, tzinfo=timezone.utc)}),
            ('delete', {'row_count': 11, 'updated_at': datetime.fromisoformat(TEST_SNAPSHOT['updated_at'])}),
        )
        for change, marker in changed_markers:
            with self.subTest(change=change):
                connection = MagicMock()
                cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
                cursor.fetchall.return_value = []
                cursor.fetchone.return_value = marker
                with patch.object(analytics_server, 'DATABASE_URL', 'synthetic-postgres'), \
                        patch.object(analytics_server.psycopg2, 'connect', return_value=connection):
                    with self.assertRaisesRegex(ValueError, 'analytics_snapshot_changed'):
                        _query('2026-01-01', '2026-01-31', 'USD', 2, '2026-01-03',
                               TEST_SNAPSHOT)

    def test_unknown_dataset_is_denied_before_gold_query(self):
        with patch('analytics_server._authorized', return_value=True), \
                patch('analytics_server._query') as query:
            status, body = call_revenue('dataset=private_dataset')
        self.assertEqual(status, '404 Not Found')
        self.assertEqual(body, b'{"error":"dataset_not_found"}')
        query.assert_not_called()

    def test_booking_feature_route_rejects_ambiguous_or_unknown_query_fields(self):
        for query_string in ('booking_id=a&booking_id=b',
                             'as_of=2026-12-22T00%3A00%3A00Z&as_of=2026-12-23T00%3A00%3A00Z',
                             'booking_id=a&tenant_id=tenant-a', 'x=' + 'a' * 2048):
            with self.subTest(query_string=query_string[:40]), \
                    patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._booking_feature_vector') as feature_vector:
                status, body = call_revenue(
                    query_string, '/v1/features/booking')
            self.assertEqual(status, '400 Bad Request')
            self.assertEqual(body, b'{"error":"invalid_query"}')
            feature_vector.assert_not_called()

    def test_booking_feature_route_requires_valid_timezone_aware_as_of(self):
        for as_of in ('not-a-date', '2026-12-22T00:00:00'):
            with self.subTest(as_of=as_of), \
                    patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._booking_feature_vector') as feature_vector:
                status, body = call_revenue(
                    f'booking_id=booking-1&as_of={as_of}', '/v1/features/booking')
            self.assertEqual(status, '422 Unprocessable Entity')
            self.assertEqual(body, b'{"error":"invalid_as_of"}')
            feature_vector.assert_not_called()

    def test_booking_feature_route_passes_aware_cutoff_to_feature_query(self):
        expected = {'feature_version': 'booking-history-v1',
                    'snapshot_as_of': '2026-12-22T00:00:00+00:00'}
        with patch('analytics_server._authorized', return_value=True), \
                patch('analytics_server._booking_feature_vector', return_value=expected) as feature_vector:
            status, body = call_revenue(
                'booking_id=booking-1&as_of=2026-12-22T00%3A00%3A00Z',
                '/v1/features/booking')
        self.assertEqual(status, '200 OK')
        self.assertEqual(json.loads(body), expected)
        booking_id, as_of = feature_vector.call_args.args
        self.assertEqual(booking_id, 'booking-1')
        self.assertEqual(as_of, datetime(2026, 12, 22, tzinfo=UTC))

    def test_booking_feature_data_contract_error_is_sanitized_as_service_failure(self):
        with patch('analytics_server._authorized', return_value=True), \
                patch('analytics_server._booking_feature_vector',
                      side_effect=ValueError('invalid_booking_event: synthetic detail')):
            status, body = call_revenue(
                'booking_id=booking-1', '/v1/features/booking')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, b'{"error":"feature_store_unavailable"}')
        self.assertNotIn(b'synthetic detail', body)

    def test_booking_feature_route_reports_missing_database_as_service_failure(self):
        with patch('analytics_server._authorized', return_value=True), \
                patch.object(analytics_server, 'DATABASE_URL', ''), \
                patch.object(analytics_server.psycopg2, 'connect') as connect:
            status, body = call_revenue(
                'booking_id=booking-1', '/v1/features/booking')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, b'{"error":"feature_store_unavailable"}')
        connect.assert_not_called()

    def test_unsupported_currency_is_rejected_before_query(self):
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query') as query:
            status, body = call_revenue('currency_code=VND')
        self.assertEqual(status, '400 Bad Request')
        self.assertEqual(body, b'{"error":"unsupported_currency"}')
        query.assert_not_called()

    def test_duplicate_analytics_filters_are_rejected_before_query(self):
        for query_string in ('start=2026-01-01&start=2026-01-02',
                             'from=2026-01-01&from=2026-01-02',
                             'end=2026-01-01&end=2026-01-02',
                             'to=2026-01-01&to=2026-01-02',
                             'currency_code=USD&currency_code=EUR',
                             'dataset=gold_daily_revenue&dataset=gold_daily_revenue',
                             'limit=10&limit=20', 'cursor=one&cursor=two'):
            with self.subTest(query_string=query_string), \
                    patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._query') as query:
                status, body = call_revenue(query_string)
            self.assertEqual(status, '400 Bad Request')
            self.assertEqual(body, b'{"error":"duplicate_query_parameter"}')
            query.assert_not_called()

    def test_reversed_date_window_is_rejected_before_query(self):
        with patch('analytics_server._authorized', return_value=True), \
             patch('analytics_server._query') as query:
            status, body = call_revenue('start=2026-01-02&end=2026-01-01')
        self.assertEqual(status, '400 Bad Request')
        self.assertEqual(body, b'{"error":"invalid_date"}')
        query.assert_not_called()

    def test_portfolio_mart_route_is_authenticated_and_uses_allowlisted_dataset(self):
        rows = [{'date_key': '2026-12-01', 'product_key': 1, 'currency_code': 'USD',
                 'ordered_units': 4, 'paid_units': 3, 'revenue_cents': 1200,
                 'paid_orders': 2, 'cancelled_lines': 1}]
        with patch('analytics_server._authorized', return_value=True), \
                patch('analytics_server._portfolio_mart_rows', return_value=rows) as query:
            status, body = call_revenue('dataset=sales_performance&limit=10',
                                        '/v1/analytics/portfolio-marts')
        self.assertEqual(status, '200 OK')
        self.assertEqual(json.loads(body), {
            'dataset': 'sales_performance', 'rows': rows,
            'contract_version': 'portfolio-star-v2'})
        query.assert_called_once_with('sales_performance', 10)

    def test_portfolio_mart_route_rejects_unauthorized_request_before_database(self):
        with patch('analytics_server._authorized', return_value=False), \
                patch('analytics_server._portfolio_mart_rows') as query:
            status, body = call_revenue('', '/v1/analytics/portfolio-marts')
        self.assertEqual(status, '401 Unauthorized')
        self.assertEqual(body, b'{"error":"unauthorized"}')
        query.assert_not_called()

    def test_portfolio_mart_route_rejects_untrusted_identifiers_and_query_injection(self):
        for query_string in ('dataset=mart_sales_performance',
                             'dataset=sales_performance&dataset=demand_daily',
                             'dataset=sales_performance%3Bdrop%20table%20x',
                             'limit=101', 'limit=1&unexpected=x'):
            with self.subTest(query_string=query_string), \
                    patch('analytics_server._authorized', return_value=True), \
                    patch('analytics_server._portfolio_mart_rows') as query:
                status, body = call_revenue(query_string, '/v1/analytics/portfolio-marts')
            self.assertIn(status, {'400 Bad Request', '404 Not Found'})
            self.assertNotIn(b'drop table', body.lower())
            query.assert_not_called()

    def test_portfolio_mart_route_fails_closed_without_database(self):
        with patch('analytics_server._authorized', return_value=True), \
                patch('analytics_server._portfolio_mart_rows',
                      side_effect=RuntimeError('database unavailable')) as query:
            status, body = call_revenue('', '/v1/analytics/portfolio-marts')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, b'{"error":"portfolio_marts_unavailable"}')
        query.assert_called_once_with('sales_performance', 100)

    def test_portfolio_mart_reader_does_not_connect_without_database_configuration(self):
        with patch.object(analytics_server, 'DATABASE_URL', ''), \
                patch('analytics_server.psycopg2.connect') as connect, \
                self.assertRaisesRegex(RuntimeError, 'database_unavailable'):
            analytics_server._portfolio_mart_rows('sales_performance', 100)
        connect.assert_not_called()

    def test_portfolio_mart_reader_uses_read_only_allowlisted_view_and_closes_connection(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        column = MagicMock()
        column.name = 'product_key'
        cursor.description = [column]
        cursor.fetchall.return_value = [(7,)]
        with patch.object(analytics_server, 'DATABASE_URL', 'postgresql://synthetic-unused'), \
                patch('analytics_server.psycopg2.connect', return_value=connection):
            rows = analytics_server._portfolio_mart_rows('demand_daily', 3)
        self.assertEqual(rows, [{'product_key': 7}])
        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertEqual(statements[0], 'SET TRANSACTION READ ONLY')
        self.assertIn('current_mart_demand_daily ORDER BY date_key, product_key LIMIT %s',
                      statements[-1])
        self.assertEqual(cursor.execute.call_args_list[-1].args[1], (3,))
        connection.close.assert_called_once_with()

if __name__ == '__main__':
    unittest.main()
