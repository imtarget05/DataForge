import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from analytics_server import _forecast_dashboard_summary, application
from train_forecast import _holdout_points_for_dashboard, _is_builtin_synthetic_fixture


def manifest():
    return {
        'model_name': 'DataForgeDailyRevenue', 'model_version': '7',
        'feature_version': 'daily-revenue-lag-v1',
        'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
        'promotion_status': 'promoted', 'source': 'csv_fixture',
        'holdout_points_source': 'deterministic_synthetic_fixture',
        'metrics': {'candidate_wape': 0.125, 'baseline_wape': 0.2, 'test_rows': 2},
        'holdout_predictions': [
            {'event_date': '2026-12-01', 'actual_revenue_cents': 1200,
             'forecast_revenue_cents': 1180},
            {'event_date': '2026-12-02', 'actual_revenue_cents': 1400,
             'forecast_revenue_cents': 1450},
        ],
    }


class ForecastDashboardContractTests(unittest.TestCase):
    @staticmethod
    def request(token='synthetic-token'):
        statuses = []
        environ = {
            'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/analytics/forecast',
            'QUERY_STRING': '', 'CONTENT_LENGTH': '0', 'wsgi.input': io.BytesIO(),
            'HTTP_AUTHORIZATION': f'Bearer {token}' if token else '',
        }
        body = b''.join(application(environ, lambda status, _headers: statuses.append(status)))
        return statuses[-1], json.loads(body)

    def test_holdout_point_export_pairs_dates_and_rejects_invalid_predictions(self):
        frame = pd.DataFrame({
            'event_date': pd.to_datetime(['2026-12-01', '2026-12-02']),
            'revenue_cents': [1200, 1400],
        })
        points = _holdout_points_for_dashboard(frame, [1180.4, 1450.6])
        self.assertEqual(points, [
            {'event_date': '2026-12-01', 'actual_revenue_cents': 1200,
             'forecast_revenue_cents': 1180},
            {'event_date': '2026-12-02', 'actual_revenue_cents': 1400,
             'forecast_revenue_cents': 1451},
        ])
        with self.assertRaisesRegex(ValueError, 'invalid_forecast_holdout_predictions'):
            _holdout_points_for_dashboard(frame, [float('nan'), 1.0])

    def test_only_default_repository_fixture_is_marked_synthetic(self):
        self.assertTrue(_is_builtin_synthetic_fixture(
            input_frame=None, input_path=None, input_daily_rows=None, database_url=None))
        for override in (
                {'input_frame': pd.DataFrame()},
                {'input_path': Path('/tmp/custom.csv')},
                {'input_daily_rows': []},
                {'database_url': 'postgresql://synthetic-test'},
        ):
            values = {'input_frame': None, 'input_path': None,
                      'input_daily_rows': None, 'database_url': None, **override}
            with self.subTest(override=tuple(override)):
                self.assertFalse(_is_builtin_synthetic_fixture(**values))

    def test_summary_exposes_only_promoted_model_and_validated_synthetic_points(self):
        result = _forecast_dashboard_summary(manifest())
        self.assertEqual(result, {
            'model_name': 'DataForgeDailyRevenue', 'model_version': 7,
            'target_metric': 'revenue_cents', 'source': 'csv_fixture',
            'candidate_wape': 0.125, 'baseline_wape': 0.2,
            'holdout_points_source': 'deterministic_synthetic_fixture',
            'holdout_predictions': manifest()['holdout_predictions'],
        })

    def test_summary_rejects_pending_or_malformed_holdout_manifest(self):
        incompatible = manifest()
        incompatible['features'] = ['day_index']
        with self.assertRaisesRegex(RuntimeError, 'feature_contract_mismatch'):
            _forecast_dashboard_summary(incompatible)
        pending = manifest()
        pending['promotion_status'] = 'pending_approval'
        with self.assertRaisesRegex(RuntimeError, 'model_not_promoted'):
            _forecast_dashboard_summary(pending)
        malformed = manifest()
        malformed['holdout_predictions'][1]['event_date'] = '2026-12-01'
        with self.assertRaisesRegex(RuntimeError, 'points_invalid'):
            _forecast_dashboard_summary(malformed)
        truncated = manifest()
        truncated['holdout_predictions'].pop()
        with self.assertRaisesRegex(RuntimeError, 'points_invalid'):
            _forecast_dashboard_summary(truncated)
        private = manifest()
        private['source'] = 'canonical_database'
        with self.assertRaisesRegex(RuntimeError, 'points_source_invalid'):
            _forecast_dashboard_summary(private)
        private['holdout_points_source'] = None
        private['holdout_predictions'] = []
        private['metrics']['test_rows'] = 900
        self.assertEqual(_forecast_dashboard_summary(private)['holdout_predictions'], [])

    def test_endpoint_requires_auth_and_returns_sanitized_promoted_summary(self):
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch('analytics_server._forecast_manifest_path') as resolve_path:
            status, body = self.request(token='wrong')
        self.assertEqual(status, '401 Unauthorized')
        self.assertEqual(body, {'error': 'unauthorized'})
        resolve_path.assert_not_called()

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'forecast_model.json'
            path.write_text(json.dumps(manifest()))
            with patch('analytics_server.TOKEN', 'synthetic-token'), \
                    patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': directory}):
                status, body = self.request()
        self.assertEqual(status, '200 OK')
        self.assertEqual(body['candidate_wape'], 0.125)
        self.assertEqual(len(body['holdout_predictions']), 2)
        self.assertNotIn('tracking_uri', body)
        self.assertNotIn('candidate_path', body)

    def test_endpoint_reports_unavailable_without_a_promoted_manifest(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': directory}):
            status, body = self.request()
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, {'error': 'forecast_unavailable'})


if __name__ == '__main__':
    unittest.main()
