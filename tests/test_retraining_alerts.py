import json
import os
import tempfile
import unittest
from unittest.mock import Mock, patch

from data_exporters import run_candidate_retraining as alerts


class RetrainingAlertTests(unittest.TestCase):
    @patch('data_exporters.run_candidate_retraining.urlopen')
    def test_failure_alert_is_authenticated_and_redacted(self, urlopen):
        urlopen.return_value.__enter__.return_value.status = 202
        error = RuntimeError('secret database URL must not be included')
        alerts.send_retraining_failure_alert(error, 'https://alerts.example.test/hook', 'local-token')
        request = urlopen.call_args.args[0]
        payload = json.loads(request.data)
        self.assertEqual(request.get_method(), 'POST')
        self.assertEqual(request.get_header('Authorization'), 'Bearer local-token')
        self.assertEqual(payload['event'], 'forecast_retraining_failed')
        self.assertEqual(payload['error_type'], 'RuntimeError')
        self.assertNotIn('secret database URL', request.data.decode())

    @patch('data_exporters.run_candidate_retraining.send_retraining_failure_alert')
    def test_pipeline_failure_is_alerted_and_original_error_is_preserved(self, send_alert):
        failure = RuntimeError('trainer failed')
        logger = Mock()
        with self.assertRaisesRegex(RuntimeError, 'trainer failed'):
            alerts.run_with_failure_alert(lambda: (_ for _ in ()).throw(failure),
                                                     'https://alerts.example.test/hook', 'token', logger)
        send_alert.assert_called_once_with(failure, 'https://alerts.example.test/hook', 'token')

    @patch('data_exporters.run_candidate_retraining.send_retraining_failure_alert', side_effect=TimeoutError('timeout'))
    def test_alert_failure_does_not_mask_pipeline_failure(self, send_alert):
        failure = ValueError('invalid training output')
        logger = Mock()
        with self.assertRaisesRegex(ValueError, 'invalid training output'):
            alerts.run_with_failure_alert(lambda: (_ for _ in ()).throw(failure),
                                                     'https://alerts.example.test/hook', 'token', logger)
        logger.warning.assert_called_once()
        send_alert.assert_called_once()

    def test_unconfigured_webhook_is_noop(self):
        with patch('data_exporters.run_candidate_retraining.urlopen') as urlopen:
            alerts.send_retraining_failure_alert(RuntimeError('failure'), '')
        urlopen.assert_not_called()

    def test_candidate_trainer_failure_does_not_expose_stderr(self):
        class DriftResponse:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            @staticmethod
            def read():
                return b'{"status":"drift","psi":0.8,"threshold":0.25,"labels_available":true}'

        from data_exporters.run_candidate_retraining import _run_candidate_retraining
        import pandas as pd

        with tempfile.TemporaryDirectory() as temporary:
            with open(f'{temporary}/forecast_model.json', 'w') as handle:
                json.dump({'train_end': '2026-11-21',
                           'tracking_uri': 'sqlite:///synthetic-mlflow.db'}, handle)
            with patch('urllib.request.urlopen', return_value=DriftResponse()), \
                    patch('subprocess.run', return_value=Mock(returncode=1, stderr='synthetic secret output')) as trainer:
                with self.assertRaisesRegex(RuntimeError, 'exit code 1') as raised:
                    _run_candidate_retraining(
                        pd.DataFrame({'event_date': pd.date_range('2026-11-22', periods=30),
                                      'revenue_cents': range(30),
                                      'currency_code': ['USD'] * 30}),
                        {'DATAFORGE_ANALYTICS_TOKEN': 'synthetic-token',
                         'DATAFORGE_ARTIFACTS_DIR': temporary})
                command = trainer.call_args.args[0]
                input_path = command[command.index('--input') + 1]
                self.assertFalse(os.path.exists(input_path))
        self.assertNotIn('synthetic secret output', str(raised.exception))

    @patch.dict(os.environ, {'DATAFORGE_RETRAINING_ALERT_WEBHOOK': 'https://alerts.example.test/hook',
                             'DATAFORGE_RETRAINING_ALERT_TOKEN': 'local-token',
                             'DATAFORGE_ANALYTICS_TOKEN': 'existing-process-token'})
    @patch('data_exporters.run_candidate_retraining.send_retraining_failure_alert')
    @patch('data_exporters.run_candidate_retraining._run_candidate_retraining', side_effect=RuntimeError('trainer failed'))
    def test_mage_exporter_is_wired_to_failure_alert(self, run_candidate, send_alert):
        from data_exporters.run_candidate_retraining import run_candidate_retraining
        with self.assertRaisesRegex(RuntimeError, 'trainer failed'):
            run_candidate_retraining(None, DATAFORGE_ANALYTICS_TOKEN='synthetic-run-token')
        run_candidate.assert_called_once()
        self.assertEqual(os.environ['DATAFORGE_ANALYTICS_TOKEN'], 'existing-process-token')
        worker_env = run_candidate.call_args.args[1]
        self.assertEqual(worker_env['DATAFORGE_ANALYTICS_TOKEN'], 'synthetic-run-token')
        send_alert.assert_called_once()
