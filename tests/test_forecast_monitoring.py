import json
import os
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import analytics_server
from analytics_server import (
    _clear_forecast_observations,
    _forecast_drift_summary,
    _record_forecast_observation,
    _unique_forecast_windows,
)


class ForecastMonitoringTests(unittest.TestCase):
    def test_labels_available_requires_30_contiguous_gold_days_after_training(self):
        from datetime import date

        connection = MagicMock()
        database = connection.__enter__.return_value
        cursor = database.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = (30, date(2026, 1, 2), date(2026, 1, 31))
        with patch('analytics_server.DATABASE_URL', 'synthetic-postgres'), \
                patch('analytics_server.psycopg2.connect', return_value=connection) as connect:
            self.assertTrue(analytics_server._forecast_labels_available(
                date(2026, 1, 1), as_of=date(2026, 1, 31)))
        connect.assert_called_once_with('synthetic-postgres')
        database.set_session.assert_called_once_with(
            isolation_level='REPEATABLE READ', readonly=True)
        query, params = cursor.execute.call_args.args
        self.assertIn('FROM public.gold_daily_revenue', query)
        self.assertIn('WHERE currency_code=%s AND event_date>%s::date', query)
        self.assertIn('AND event_date<=%s::date', query)
        self.assertEqual(params, ('USD', date(2026, 1, 1), date(2026, 1, 31)))

        cursor.fetchone.return_value = (29, date(2026, 1, 2), date(2026, 1, 31))
        with patch('analytics_server.DATABASE_URL', 'synthetic-postgres'), \
                patch('analytics_server.psycopg2.connect', return_value=connection):
            self.assertFalse(analytics_server._forecast_labels_available(
                date(2026, 1, 1), as_of=date(2026, 1, 31)))

        cursor.fetchone.return_value = (31, date(2026, 1, 2), date(2026, 2, 1))
        with patch('analytics_server.DATABASE_URL', 'synthetic-postgres'), \
                patch('analytics_server.psycopg2.connect', return_value=connection):
            self.assertFalse(analytics_server._forecast_labels_available(
                date(2026, 1, 1), as_of=date(2026, 1, 31)))

    def test_erasure_clears_only_the_requested_model_version(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
                os.environ, {'DATAFORGE_MONITORING_DB': f'{directory}/monitor.sqlite'}):
            _record_forecast_observation([1.0] * 14, '6', '2026-12-01')
            _record_forecast_observation([2.0] * 14, '6', '2026-12-02')
            _record_forecast_observation([3.0] * 14, '7', '2026-12-03')
            deleted = _clear_forecast_observations('6')
            with sqlite3.connect(f'{directory}/monitor.sqlite') as db:
                remaining = db.execute(
                    'SELECT model_version,target_date FROM forecast_observations ORDER BY target_date'
                ).fetchall()
        self.assertEqual(deleted, 2)
        self.assertEqual(remaining, [('7', '2026-12-03')])

    def test_repeated_target_dates_count_as_one_prediction_window(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {'DATAFORGE_MONITORING_DB': f'{directory}/monitor.sqlite'}):
            for index in range(5):
                _record_forecast_observation([float(index)] * 14, '6', '2026-12-01')
            summary = _forecast_drift_summary({'model_version': 6, 'train_end': '2026-12-20'})
        self.assertEqual(summary['status'], 'unknown')
        self.assertEqual(summary['prediction_windows'], 1)

    def test_latest_observation_is_used_for_each_target_date(self):
        observations = [
            ('2026-12-01', '2026-12-21 00:00:00', 1, json.dumps([1] * 14)),
            ('2026-12-01', '2026-12-22 00:00:00', 2, json.dumps([2] * 14)),
            ('2026-12-02', '2026-12-22 00:00:00', 3, json.dumps([3] * 14)),
            ('2026-12-02', '2026-12-22 00:00:00', 4, json.dumps([4] * 14)),
        ]
        self.assertEqual(_unique_forecast_windows(observations), [[2.0] * 14, [4.0] * 14])

    def test_invalid_observation_is_rejected_before_monitoring_db_creation(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
                os.environ, {'DATAFORGE_MONITORING_DB': f'{directory}/nested/monitor.sqlite'}):
            with self.assertRaisesRegex(ValueError, 'invalid_forecast_observation'):
                _record_forecast_observation([float('nan')] * 14, '6', '2026-12-01')
            self.assertFalse(os.path.exists(f'{directory}/nested/monitor.sqlite'))

    def test_corrupt_stored_window_reports_unknown(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
                os.environ, {'DATAFORGE_MONITORING_DB': f'{directory}/monitor.sqlite'}):
            for index in range(4):
                _record_forecast_observation([10_000_000.0] * 14, '6', f'2026-12-0{index + 1}')
            with sqlite3.connect(f'{directory}/monitor.sqlite') as db:
                db.execute('''INSERT INTO forecast_observations
                              (id,target_date,model_version,history_json) VALUES (?,?,?,?)''',
                           ('corrupt', '2026-12-05', '6', json.dumps([float('nan')] * 14)))
            summary = _forecast_drift_summary({'model_version': 6, 'train_end': '2026-12-20'})
        self.assertEqual(summary['status'], 'unknown')
        self.assertEqual(summary['reason'], 'invalid_observation_window')

    def test_invalid_drift_threshold_reports_unknown(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
                os.environ, {'DATAFORGE_MONITORING_DB': f'{directory}/monitor.sqlite',
                             'DATAFORGE_DRIFT_PSI_THRESHOLD': 'nan'}):
            for index in range(5):
                _record_forecast_observation([10_000_000.0] * 14, '6', f'2026-12-0{index + 1}')
            summary = _forecast_drift_summary({'model_version': 6, 'train_end': '2026-12-20'})
        self.assertEqual(summary['status'], 'unknown')
        self.assertEqual(summary['reason'], 'invalid_drift_threshold')

    def test_no_prediction_labels_or_insufficient_windows_report_unknown(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {'DATAFORGE_MONITORING_DB': f'{directory}/monitor.sqlite'}):
            summary = _forecast_drift_summary({'model_version': 6, 'train_end': '2026-12-20'})
        self.assertEqual(summary['status'], 'unknown')
        self.assertFalse(summary['labels_available'])

    def test_covariate_drift_report_uses_observed_prediction_windows(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {'DATAFORGE_MONITORING_DB': f'{directory}/monitor.sqlite'}):
            manifest = {'model_version': 6, 'train_end': '2026-12-20'}
            for index in range(5):
                _record_forecast_observation([10_000_000.0] * 14, '6', f'2026-12-{index + 1:02d}')
            summary = _forecast_drift_summary(manifest)
        self.assertEqual(summary['status'], 'drift')
        self.assertEqual(summary['prediction_windows'], 5)
        self.assertFalse(summary['labels_available'])
        self.assertGreater(summary['psi'], summary['threshold'])


if __name__ == '__main__':
    unittest.main()
