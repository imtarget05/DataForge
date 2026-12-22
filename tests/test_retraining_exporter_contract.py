import hashlib
import json
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd

from data_exporters.run_candidate_retraining import (
    _candidate_dates_match_frame,
    _has_contiguous_labels_after,
    _run_candidate_retraining,
    _valid_pending_candidate,
)


class DriftResponse:
    def __init__(self, payload=b'{"status":"drift","psi":0.8,"labels_available":false}'):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self):
        return self.payload


class RetrainingExporterContractTests(unittest.TestCase):
    def test_candidate_cutoffs_match_exact_training_frame_split(self):
        frame = pd.DataFrame({
            'event_date': pd.date_range('2026-11-22', periods=30),
            'revenue_cents': range(30), 'currency_code': ['USD'] * 30,
        })
        ordered = frame.event_date
        split = int((len(frame) - 14) * 0.8)
        candidate = {
            'train_end': ordered.iloc[14 + split - 1].date().isoformat(),
            'test_start': ordered.iloc[14 + split].date().isoformat(),
            'last_observed_date': ordered.iloc[-1].date().isoformat(),
        }
        self.assertTrue(_candidate_dates_match_frame(candidate, frame))
        shifted = {key: (pd.Timestamp(value) + pd.Timedelta(days=1)).date().isoformat()
                   for key, value in candidate.items()}
        self.assertFalse(_candidate_dates_match_frame(shifted, frame))

    def run_exporter(self, promotion_status, candidate_count=1,
                     drift_payload=b'{"status":"drift","psi":0.8,"threshold":0.25,"labels_available":true}',
                     training_end='2026-11-21', candidate_overrides=None,
                     malformed_candidate=False, candidate_escapes=False,
                     worker_environment=None):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        artifacts = Path(temporary.name)
        (artifacts / 'forecast_model.json').write_text(json.dumps({
            'train_end': training_end, 'tracking_uri': 'sqlite:///synthetic-mlflow.db'}))
        self.trainer_input_path = None
        self.trainer_input = None
        self.trainer_env = None
        self.trainer_kwargs = None
        self.trainer_input_mode = None

        def trainer(args, **_kwargs):
            self.trainer_input_path = Path(args[args.index('--input') + 1])
            self.trainer_input_mode = stat.S_IMODE(self.trainer_input_path.stat().st_mode)
            self.trainer_input = pd.read_csv(self.trainer_input_path)
            self.trainer_env = _kwargs['env']
            self.trainer_kwargs = _kwargs
            candidate_dir = artifacts / 'candidates'
            candidate_dir.mkdir(exist_ok=True)
            for index in range(candidate_count):
                candidate_path = candidate_dir / f'synthetic-candidate-{index}.json'
                ordered_dates = pd.to_datetime(self.trainer_input.event_date).sort_values().reset_index(drop=True)
                split = int((len(ordered_dates) - 14) * 0.8)
                candidate = {
                    'promotion_status': promotion_status,
                    'model_version': 3 + index,
                    'model_name': 'DataForgeDailyRevenue',
                    'run_id': f'synthetic-run-{index}',
                    'tracking_uri': _kwargs['env']['MLFLOW_TRACKING_URI'],
                    'feature_version': 'daily-revenue-lag-v1',
                    'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
                    'train_end': ordered_dates.iloc[14 + split - 1].date().isoformat(),
                    'test_start': ordered_dates.iloc[14 + split].date().isoformat(),
                    'last_observed_date': ordered_dates.iloc[-1].date().isoformat(),
                    'artifacts_dir': str(artifacts.resolve()),
                    'candidate_path': str(candidate_path.resolve()),
                    'metrics': {'baseline_wape': 0.4, 'candidate_wape': 0.3},
                }
                if candidate_overrides:
                    candidate.update(candidate_overrides)
                if candidate_escapes:
                    outside = artifacts.parent / f'outside-candidate-{index}.json'
                    self.addCleanup(outside.unlink, missing_ok=True)
                    candidate['candidate_path'] = str(outside.resolve())
                    candidate_path.symlink_to(outside)
                    outside.write_text('{')
                else:
                    candidate_path.write_text(
                        '{' if malformed_candidate else json.dumps(candidate))
            return subprocess.CompletedProcess(args, 0, stdout='', stderr='')

        frame = pd.DataFrame({'event_date': pd.date_range('2026-11-22', periods=30),
                              'revenue_cents': range(30),
                              'currency_code': ['USD'] * 30})
        with patch('urllib.request.urlopen', return_value=DriftResponse(drift_payload)), \
                patch('subprocess.run', side_effect=trainer) as run:
            outcome = None
            error = None
            try:
                environment = {
                    'DATAFORGE_ANALYTICS_TOKEN': 'synthetic-token',
                    'DATAFORGE_ARTIFACTS_DIR': str(artifacts),
                }
                if worker_environment:
                    environment.update(worker_environment)
                outcome = _run_candidate_retraining(
                    frame, environment)
            except RuntimeError as caught:
                error = caught
        return outcome, error, run.call_args.args[0] if run.called else None

    def test_candidate_only_command_returns_pending_candidate(self):
        result, error, command = self.run_exporter('pending_approval')
        self.assertIsNone(error)
        self.assertEqual(result['status'], 'pending_approval')
        self.assertEqual(result['candidate']['promotion_status'], 'pending_approval')
        expected_ref = f"sha256:{hashlib.sha256(Path(result['candidate']['candidate_path']).read_bytes()).hexdigest()}"
        self.assertEqual(result['acceptance_report_ref'], expected_ref)
        self.assertIn('--candidate-only', command)
        self.assertEqual(list(self.trainer_input.revenue_cents), list(range(30)))
        self.assertIs(self.trainer_kwargs['stdout'], subprocess.DEVNULL)
        self.assertIs(self.trainer_kwargs['stderr'], subprocess.DEVNULL)
        self.assertNotIn('capture_output', self.trainer_kwargs)
        self.assertEqual(self.trainer_input_mode, 0o600)
        self.assertEqual(list(self.trainer_input.columns),
                         ['event_date', 'revenue_cents', 'currency_code'])
        self.assertFalse(self.trainer_input_path.exists())

    def test_already_promoted_manifest_fails_closed(self):
        result, error, _command = self.run_exporter('promoted')
        self.assertIsNone(result)
        self.assertRegex(str(error), 'did not leave the model pending approval')

    def test_zero_or_multiple_new_manifests_fail_closed(self):
        for candidate_count in (0, 2):
            with self.subTest(candidate_count=candidate_count):
                result, error, _command = self.run_exporter(
                    'pending_approval', candidate_count=candidate_count)
                self.assertIsNone(result)
                self.assertRegex(str(error),
                                 'did not create exactly one new candidate manifest')

    def test_candidate_identity_paths_and_metrics_are_verified(self):
        invalid_candidates = (
            {'model_name': 'OtherModel'},
            {'model_version': 0},
            {'run_id': ''},
            {'tracking_uri': 'sqlite:///other.db'},
            {'feature_version': None},
            {'feature_version': 'unknown-v2'},
            {'features': ['day_index', 'day_of_week', 'lag_14', 'weekly_delta']},
            {'train_end': 'invalid-date'},
            {'test_start': '2026-11-22'},
            {'last_observed_date': '2026-11-20'},
            {'artifacts_dir': '/other/artifacts'},
            {'candidate_path': '/other/candidate.json'},
            {'metrics': {'baseline_wape': 0.3, 'candidate_wape': 0.3}},
            {'metrics': {'baseline_wape': float('nan'), 'candidate_wape': 0.2}},
        )
        for overrides in invalid_candidates:
            with self.subTest(overrides=overrides):
                result, error, _command = self.run_exporter(
                    'pending_approval', candidate_overrides=overrides)
                self.assertIsNone(result)
                self.assertRegex(str(error), 'invalid identity or metric gate')

    def test_invalid_candidate_json_fails_closed(self):
        result, error, _command = self.run_exporter(
            'pending_approval', malformed_candidate=True)
        self.assertIsNone(result)
        self.assertRegex(str(error), 'invalid candidate manifest')

    def test_candidate_path_must_resolve_inside_run_candidate_directory(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifacts = root / 'artifacts'
            outside = root / 'candidate.json'
            self.assertFalse(_valid_pending_candidate(
                {}, outside, artifacts, 'sqlite:///synthetic-mlflow.db'))

    def test_candidate_symlink_outside_run_directory_is_rejected_before_read(self):
        result, error, _command = self.run_exporter(
            'pending_approval', candidate_escapes=True)
        self.assertIsNone(result)
        self.assertRegex(str(error), 'outside the run directory')

    def test_trainer_subprocess_does_not_receive_dataforge_secrets_or_urls(self):
        result, error, _command = self.run_exporter(
            'pending_approval', worker_environment={
                'DATAFORGE_DATABASE_URL': 'synthetic-db-secret',
                'DATAFORGE_SOURCE_DATABASE_URL': 'synthetic-source-secret',
                'DATAFORGE_RETRAINING_ALERT_TOKEN': 'synthetic-alert-secret',
                'AWS_SECRET_ACCESS_KEY': 'synthetic-cloud-secret',
                'GITHUB_TOKEN': 'synthetic-source-control-secret',
                'DATABASE_URL': 'synthetic-generic-db-secret',
                'PATH': '/synthetic/bin',
                'HOME': '/synthetic/home',
            })
        self.assertIsNone(error)
        self.assertEqual(result['status'], 'pending_approval')
        self.assertEqual(self.trainer_env['MLFLOW_TRACKING_URI'],
                         'sqlite:///synthetic-mlflow.db')
        self.assertEqual(self.trainer_env, {
            'PATH': '/synthetic/bin', 'HOME': '/synthetic/home',
            'MLFLOW_TRACKING_URI': 'sqlite:///synthetic-mlflow.db',
        })
        for name in ('DATAFORGE_DATABASE_URL', 'DATAFORGE_SOURCE_DATABASE_URL',
                     'DATAFORGE_RETRAINING_ALERT_TOKEN', 'AWS_SECRET_ACCESS_KEY',
                     'GITHUB_TOKEN', 'DATABASE_URL'):
            self.assertNotIn(name, self.trainer_env)

    def test_invalid_drift_response_fails_closed_without_training(self):
        for payload in (
                b'{', b'[]', b'null', b'{"status":"unexpected"}', b'{"psi":0.8}',
                b'{"status":"drift","psi":0.8,"threshold":0.25}',
                b'{"status":"drift","psi":0.1,"threshold":0.25}',
                b'{"status":"stable","psi":0.8,"threshold":0.25}',
                b'{"status":"drift","psi":0.8,"threshold":0.25,"labels_available":"true"}',
                b'{"status":"drift","psi":NaN,"threshold":0.25}',
                b'{"status":"drift","psi":0.8,"threshold":0}',
        ):
            with self.subTest(payload=payload):
                result, error, command = self.run_exporter(
                    'pending_approval', drift_payload=payload)
                self.assertIsNone(result)
                self.assertEqual(str(error),
                                 'Drift endpoint returned an invalid response')
                self.assertIsNone(command)

    def test_drift_without_observed_labels_skips_training_even_with_large_fixture(self):
        payload = (b'{"status":"drift","psi":0.8,"threshold":0.25,'
                   b'"labels_available":false}')
        result, error, command = self.run_exporter('pending_approval', drift_payload=payload)
        self.assertIsNone(error)
        self.assertEqual(result['status'], 'skipped_insufficient_labels')
        self.assertEqual(result['reason'], 'labels_unavailable')
        self.assertEqual(result['labeled_rows'], 30)
        self.assertIsNone(command)

    def test_drift_with_api_labels_but_no_new_contiguous_frame_skips_training(self):
        result, error, command = self.run_exporter(
            'pending_approval', training_end='2026-12-21')
        self.assertIsNone(error)
        self.assertEqual(result['status'], 'skipped_insufficient_labels')
        self.assertEqual(result['reason'], 'label_window_mismatch')
        self.assertIsNone(command)

    def test_label_frame_contract_rejects_duplicates_bad_values_and_non_usd(self):
        frame = pd.DataFrame({
            'event_date': pd.date_range('2026-11-22', periods=30),
            'revenue_cents': range(30),
            'currency_code': ['USD'] * 30,
        })
        training_end = pd.Timestamp('2026-11-21').date()
        as_of = pd.Timestamp('2026-12-21').date()
        self.assertTrue(_has_contiguous_labels_after(frame, training_end, as_of=as_of))
        # Datetime cutoffs are interpreted on the UTC calendar used by the
        # retraining label query, not the caller's local calendar.
        self.assertFalse(_has_contiguous_labels_after(
            frame, training_end, as_of=pd.Timestamp('2026-12-21T00:30:00+02:00')))
        self.assertTrue(_has_contiguous_labels_after(
            frame, training_end, as_of=pd.Timestamp('2026-12-21T23:30:00-05:00')))
        self.assertFalse(_has_contiguous_labels_after(
            frame, training_end, as_of=pd.Timestamp('2026-12-21T00:30:00')))
        self.assertFalse(_has_contiguous_labels_after(
            frame, training_end, as_of='2026-12-21T00:30:00'))
        invalid_frames = []
        invalid = frame.copy()
        invalid.loc[1, 'event_date'] = invalid.loc[0, 'event_date']
        invalid_frames.append(invalid)
        invalid = frame.copy()
        invalid.loc[1, 'revenue_cents'] = -1
        invalid_frames.append(invalid)
        invalid = frame.copy()
        invalid['revenue_cents'] = invalid['revenue_cents'].astype(object)
        invalid.loc[1, 'revenue_cents'] = float('inf')
        invalid_frames.append(invalid)
        invalid = frame.copy()
        invalid['revenue_cents'] = invalid['revenue_cents'].astype(object)
        invalid.loc[1, 'revenue_cents'] = 'unknown'
        invalid_frames.append(invalid)
        invalid = frame.copy()
        invalid['revenue_cents'] = invalid['revenue_cents'].astype(float) + 0.5
        invalid_frames.append(invalid)
        invalid = frame.copy()
        invalid['revenue_cents'] = invalid['revenue_cents'].astype(object)
        invalid.loc[1, 'revenue_cents'] = 2**63
        invalid_frames.append(invalid)
        invalid = frame.copy()
        invalid.loc[1, 'currency_code'] = 'EUR'
        invalid_frames.append(invalid)
        invalid = frame.copy()
        invalid.loc[1, 'currency_code'] = None
        invalid_frames.append(invalid)
        invalid = frame.copy()
        invalid.loc[1, 'currency_code'] = ' usd '
        invalid_frames.append(invalid)
        for invalid in invalid_frames:
            with self.subTest(frame=invalid):
                self.assertFalse(_has_contiguous_labels_after(
                    invalid, training_end, as_of=as_of))

        future = frame.copy()
        future.loc[future.index[-1], 'event_date'] = pd.Timestamp('2026-12-22')
        self.assertFalse(_has_contiguous_labels_after(
            future, training_end, as_of=as_of))

        non_midnight = frame.copy()
        non_midnight['event_date'] = pd.to_datetime(non_midnight['event_date'])
        non_midnight.loc[0, 'event_date'] += pd.Timedelta(hours=12)
        self.assertFalse(_has_contiguous_labels_after(
            non_midnight, training_end, as_of=as_of))
        self.assertFalse(_has_contiguous_labels_after(
            frame, training_end, minimum=0, as_of=as_of))
        self.assertFalse(_has_contiguous_labels_after(
            frame, 'not-a-date', as_of=as_of))
        self.assertFalse(_has_contiguous_labels_after(
            frame.drop(columns=['currency_code']), training_end, as_of=as_of))

    def test_unknown_and_stable_drift_statuses_skip_training(self):
        payloads = (
            (b'{"status":"unknown","labels_available":false}', 'unknown'),
            (b'{"status":"stable","psi":0.1,"threshold":0.25,"labels_available":false}',
             'stable'),
        )
        for payload, status in payloads:
            with self.subTest(status=status):
                result, error, command = self.run_exporter(
                    'pending_approval', drift_payload=payload)
                self.assertIsNone(error)
                self.assertEqual(result['status'], 'skipped_no_drift')
                self.assertEqual(result['drift_status'], status)
                self.assertIsNone(command)


if __name__ == '__main__':
    unittest.main()
