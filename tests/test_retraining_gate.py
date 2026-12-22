from __future__ import annotations

import json
import hashlib
import multiprocessing
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
from mage_ai.data_preparation.models.triggers import get_triggers_by_pipeline

import analytics_server
import retraining

ROOT = Path(__file__).resolve().parents[1]


def _hold_rollback_lock(lock_path, active, maximum):
    with analytics_server._model_rollback_lock(Path(lock_path)):
        with active.get_lock():
            active.value += 1
            maximum.value = max(maximum.value, active.value)
        time.sleep(0.05)
        with active.get_lock():
            active.value -= 1


class RetrainingGateTests(unittest.TestCase):
    @staticmethod
    def write_rollback_candidate(manifest_path, *, version=7, run_id='synthetic-run-7',
                                 train_end='2026-11-20', test_start='2026-11-21',
                                 last_observed_date='2026-12-20'):
        candidate_dir = manifest_path.parent / 'candidates'
        candidate_dir.mkdir(parents=True, exist_ok=True)
        path = candidate_dir / f'{run_id}.json'
        path.write_text(json.dumps({
            'artifacts_dir': str(manifest_path.parent.resolve()),
            'candidate_path': str(path.resolve()),
            'promotion_status': 'promoted',
            'model_name': 'DataForgeDailyRevenue', 'model_version': version,
            'run_id': run_id, 'tracking_uri': 'sqlite:///synthetic-mlflow.db',
            'feature_version': 'daily-revenue-lag-v1',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'train_end': train_end, 'test_start': test_start,
            'last_observed_date': last_observed_date,
        }))
        return path

    def test_rollback_lock_serializes_separate_processes_on_same_host(self):
        context = multiprocessing.get_context('spawn')
        with tempfile.TemporaryDirectory() as temporary:
            active = context.Value('i', 0)
            maximum = context.Value('i', 0)
            lock_path = str(Path(temporary) / 'forecast_model.json')
            processes = [context.Process(target=_hold_rollback_lock,
                                         args=(lock_path, active, maximum)) for _ in range(2)]
            for process in processes:
                process.start()
            for process in processes:
                process.join(timeout=5)
                self.assertEqual(process.exitcode, 0)
        self.assertEqual(maximum.value, 1)

    def test_rollback_success_commits_manifest_before_monitor_reset_and_audit(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary).resolve() / 'artifacts'
            model_artifacts = artifacts / 'artifacts'
            model_artifacts.mkdir(parents=True)
            manifest_path = model_artifacts / 'forecast_model.json'
            previous = {'model_name': 'DataForgeDailyRevenue', 'model_version': 8,
                        'run_id': 'synthetic-run-8', 'model_uri': 'runs:/synthetic-run-8/model',
                        'tracking_uri': 'sqlite:///synthetic-mlflow.db'}
            manifest_path.write_text(json.dumps(previous))
            self.write_rollback_candidate(manifest_path)
            client = MagicMock()
            client.get_model_version.return_value.version = '7'
            client.get_model_version.return_value.source = 'runs:/synthetic-run-7/model'
            client.get_model_version.return_value.run_id = 'synthetic-run-7'
            client.get_model_version_by_alias.side_effect = [
                SimpleNamespace(version='8'), SimpleNamespace(version='9')]
            client.get_run.return_value.data.metrics = {'wape': 0.2}

            def clear_after_manifest(version):
                self.assertEqual(version, '7')
                self.assertEqual(json.loads(manifest_path.read_text())['model_version'], 7)
                return 2

            with patch.object(analytics_server, '__file__', str(artifacts / 'analytics_server.py')), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('mlflow.sklearn.load_model', return_value=MagicMock()), \
                    patch.object(analytics_server, '_clear_forecast_observations',
                                 side_effect=clear_after_manifest):
                result = analytics_server._rollback_forecast_model('DataForgeDailyRevenue', 7, 8)
            self.assertEqual(result['outcome'], 'succeeded')
            self.assertEqual(result['from_version'], 8)
            self.assertEqual(result['to_version'], 7)
            restored = json.loads(manifest_path.read_text())
            self.assertEqual(restored['feature_version'], 'daily-revenue-lag-v1')
            self.assertEqual(restored['train_end'], '2026-11-20')
            self.assertEqual(restored['rollback_from_model_version'], 8)
            self.assertEqual(result['cleared_monitoring_windows'], 2)
            self.assertEqual(result['audit_status'], 'recorded')
            self.assertEqual(json.loads(manifest_path.read_text())['metrics'], {'wape': 0.2})
            self.assertEqual(client.set_registered_model_alias.call_args.args,
                             ('DataForgeDailyRevenue', 'champion', '7'))
            audit = (model_artifacts / 'model_rollback_audit.jsonl').read_text().splitlines()
            self.assertEqual(len(audit), 1)
            self.assertEqual(json.loads(audit[0])['outcome'], 'succeeded')

    def test_rollback_reports_committed_state_when_audit_write_fails(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary).resolve() / 'artifacts'
            model_artifacts = artifacts / 'artifacts'
            model_artifacts.mkdir(parents=True)
            manifest_path = model_artifacts / 'forecast_model.json'
            previous = {'model_name': 'DataForgeDailyRevenue', 'model_version': 8,
                        'run_id': 'synthetic-run-8', 'tracking_uri': 'sqlite:///synthetic-mlflow.db'}
            manifest_path.write_text(json.dumps(previous))
            self.write_rollback_candidate(manifest_path)
            client = MagicMock()
            client.get_model_version.return_value.version = '7'
            client.get_model_version.return_value.source = 'runs:/synthetic-run-7/model'
            client.get_model_version.return_value.run_id = 'synthetic-run-7'
            client.get_model_version_by_alias.side_effect = [
                SimpleNamespace(version='8'), SimpleNamespace(version='9')]
            client.get_run.return_value.data.metrics = {}
            original_open = Path.open

            def fail_audit_open(path, *args, **kwargs):
                if path.name == 'model_rollback_audit.jsonl':
                    raise OSError('synthetic audit write failure')
                return original_open(path, *args, **kwargs)

            with patch.object(analytics_server, '__file__', str(artifacts / 'analytics_server.py')), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('mlflow.sklearn.load_model', return_value=MagicMock()), \
                    patch.object(analytics_server, '_clear_forecast_observations', return_value=0), \
                    patch.object(Path, 'open', fail_audit_open):
                result = analytics_server._rollback_forecast_model('DataForgeDailyRevenue', 7, 8)
            self.assertEqual(result['outcome'], 'succeeded')
            self.assertEqual(result['audit_status'], 'write_failed')
            self.assertEqual(json.loads(manifest_path.read_text())['model_version'], 7)
            self.assertEqual(client.set_registered_model_alias.call_args.args,
                             ('DataForgeDailyRevenue', 'champion', '7'))

    def test_rollback_fails_closed_when_registry_returns_another_version(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary).resolve() / 'artifacts'
            artifacts.mkdir()
            manifest_path = artifacts / 'artifacts' / 'forecast_model.json'
            manifest_path.parent.mkdir()
            previous = {
                'model_name': 'DataForgeDailyRevenue', 'model_version': 8,
                'run_id': 'synthetic-run-8', 'model_uri': 'runs:/synthetic-run-8/model',
                'tracking_uri': 'sqlite:///synthetic-mlflow.db',
            }
            manifest_path.write_text(json.dumps(previous))
            client = MagicMock()
            client.get_model_version.return_value.version = '7'
            client.get_model_version.return_value.source = 'runs:/synthetic-run-7/model'
            client.get_model_version.return_value.run_id = 'synthetic-run-7'
            with patch.object(analytics_server, '__file__', str(artifacts / 'analytics_server.py')), \
                    patch.object(analytics_server.Path, 'is_file', return_value=True), \
                    patch.object(analytics_server.Path, 'read_text', return_value=json.dumps(previous)), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    self.assertRaisesRegex(RuntimeError, 'target_model_version_mismatch'):
                analytics_server._rollback_forecast_model('DataForgeDailyRevenue', 9, 8)
            client.set_registered_model_alias.assert_not_called()
            self.assertEqual(json.loads(manifest_path.read_text()), previous)
            self.assertFalse((manifest_path.parent / 'model_rollback_audit.jsonl').exists())

    def test_rollback_refuses_target_without_validated_feature_manifest(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary).resolve() / 'artifacts'
            manifest_path = artifacts / 'artifacts' / 'forecast_model.json'
            manifest_path.parent.mkdir(parents=True)
            previous = {'model_name': 'DataForgeDailyRevenue', 'model_version': 8,
                        'run_id': 'synthetic-run-8',
                        'tracking_uri': 'sqlite:///synthetic-mlflow.db'}
            manifest_path.write_text(json.dumps(previous))
            client = MagicMock()
            client.get_model_version.return_value.version = '7'
            client.get_model_version.return_value.source = 'runs:/synthetic-run-7/model'
            client.get_model_version.return_value.run_id = 'synthetic-run-7'
            client.get_model_version_by_alias.return_value.version = '8'
            with patch.object(analytics_server, '__file__', str(artifacts / 'analytics_server.py')), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('mlflow.sklearn.load_model', return_value=MagicMock()), \
                    self.assertRaisesRegex(RuntimeError, 'target_model_contract_unavailable'):
                analytics_server._rollback_forecast_model('DataForgeDailyRevenue', 7, 8)
            client.set_registered_model_alias.assert_not_called()
            self.assertEqual(json.loads(manifest_path.read_text()), previous)

    def test_rollback_manifest_lookup_rejects_duplicate_malformed_escaped_and_wrong_identity_targets(self):
        for failure in ('duplicate', 'malformed', 'escaped', 'wrong_model', 'wrong_registry'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temporary:
                manifest_path = Path(temporary) / 'artifacts' / 'forecast_model.json'
                manifest_path.parent.mkdir(parents=True)
                candidate_path = self.write_rollback_candidate(manifest_path)
                if failure == 'duplicate':
                    duplicate_path = candidate_path.parent / 'duplicate.json'
                    duplicate = json.loads(candidate_path.read_text())
                    duplicate['candidate_path'] = str(duplicate_path.resolve())
                    duplicate_path.write_text(json.dumps(duplicate))
                elif failure == 'malformed':
                    candidate_path.write_text('{invalid')
                elif failure == 'escaped':
                    outside = Path(temporary) / 'outside.json'
                    outside.write_text(candidate_path.read_text())
                    candidate_path.unlink()
                    candidate_path.symlink_to(outside)
                else:
                    candidate = json.loads(candidate_path.read_text())
                    candidate['model_name' if failure == 'wrong_model' else 'tracking_uri'] = (
                        'OtherModel' if failure == 'wrong_model' else 'sqlite:///other-registry.db')
                    candidate_path.write_text(json.dumps(candidate))
                with self.assertRaisesRegex(RuntimeError, 'target_model_contract_unavailable'):
                    analytics_server._rollback_candidate_manifest(
                        manifest_path.parent, 'DataForgeDailyRevenue', 7, 'synthetic-run-7',
                        'sqlite:///synthetic-mlflow.db')

    def test_rollback_stale_expected_revision_fails_before_alias_or_manifest_mutation(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary).resolve() / 'artifacts'
            artifacts.mkdir()
            manifest_path = artifacts / 'artifacts' / 'forecast_model.json'
            manifest_path.parent.mkdir()
            previous = {'model_name': 'DataForgeDailyRevenue', 'model_version': 8,
                        'tracking_uri': 'sqlite:///synthetic-mlflow.db'}
            manifest_path.write_text(json.dumps(previous))
            self.write_rollback_candidate(manifest_path)
            client = MagicMock()
            client.get_model_version.return_value.version = '7'
            client.get_model_version.return_value.source = 'runs:/synthetic-run-7/model'
            client.get_model_version.return_value.run_id = 'synthetic-run-7'
            client.get_model_version_by_alias.return_value.version = '8'
            model = MagicMock()
            with patch.object(analytics_server, '__file__', str(artifacts / 'analytics_server.py')), \
                    patch.object(analytics_server.Path, 'is_file', return_value=True), \
                    patch.object(analytics_server.Path, 'read_text', return_value=json.dumps(previous)), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('mlflow.sklearn.load_model', return_value=model) as load_model, \
                    self.assertRaisesRegex(RuntimeError, 'model_alias_revision_conflict'):
                analytics_server._rollback_forecast_model('DataForgeDailyRevenue', 7, 7)
            load_model.assert_not_called()
            client.set_registered_model_alias.assert_not_called()
            self.assertFalse((manifest_path.parent / 'model_rollback_audit.jsonl').exists())
            self.assertEqual(json.loads(manifest_path.read_text()), previous)

    def test_rollback_restores_alias_and_manifest_when_monitor_reset_fails(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary).resolve() / 'artifacts'
            model_artifacts = artifacts / 'artifacts'
            model_artifacts.mkdir(parents=True)
            manifest_path = model_artifacts / 'forecast_model.json'
            previous = {'model_name': 'DataForgeDailyRevenue', 'model_version': 8,
                        'run_id': 'synthetic-run-8', 'model_uri': 'runs:/synthetic-run-8/model',
                        'tracking_uri': 'sqlite:///synthetic-mlflow.db'}
            manifest_path.write_text(json.dumps(previous))
            self.write_rollback_candidate(manifest_path)
            client = MagicMock()
            client.get_model_version.return_value.version = '7'
            client.get_model_version.return_value.source = 'runs:/synthetic-run-7/model'
            client.get_model_version.return_value.run_id = 'synthetic-run-7'
            client.get_model_version_by_alias.return_value.version = '8'
            client.get_run.return_value.data.metrics = {'wape': 0.2}
            with patch.object(analytics_server, '__file__', str(artifacts / 'analytics_server.py')), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('mlflow.sklearn.load_model', return_value=MagicMock()), \
                    patch.object(analytics_server, '_clear_forecast_observations',
                                 side_effect=RuntimeError('synthetic monitor failure')) as clear:
                with self.assertRaisesRegex(RuntimeError, 'model_rollback_commit_failed'):
                    analytics_server._rollback_forecast_model('DataForgeDailyRevenue', 7, 8)
            clear.assert_called_once_with('7')
            self.assertEqual(json.loads(manifest_path.read_text()), previous)
            self.assertEqual(client.set_registered_model_alias.call_args_list[0].args,
                             ('DataForgeDailyRevenue', 'champion', '7'))
            self.assertEqual(client.set_registered_model_alias.call_args_list[1].args,
                             ('DataForgeDailyRevenue', 'champion', '8'))
            self.assertFalse((model_artifacts / 'model_rollback_audit.jsonl').exists())

    def test_rollback_does_not_clear_monitoring_when_manifest_replace_fails(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary).resolve() / 'artifacts'
            model_artifacts = artifacts / 'artifacts'
            model_artifacts.mkdir(parents=True)
            manifest_path = model_artifacts / 'forecast_model.json'
            previous = {'model_name': 'DataForgeDailyRevenue', 'model_version': 8,
                        'tracking_uri': 'sqlite:///synthetic-mlflow.db'}
            manifest_path.write_text(json.dumps(previous))
            self.write_rollback_candidate(manifest_path)
            client = MagicMock()
            client.get_model_version.return_value.version = '7'
            client.get_model_version.return_value.source = 'runs:/synthetic-run-7/model'
            client.get_model_version.return_value.run_id = 'synthetic-run-7'
            client.get_model_version_by_alias.return_value.version = '8'
            client.get_run.return_value.data.metrics = {}
            with patch.object(analytics_server, '__file__', str(artifacts / 'analytics_server.py')), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('mlflow.sklearn.load_model', return_value=MagicMock()), \
                    patch.object(Path, 'replace', side_effect=OSError('synthetic manifest failure')), \
                    patch.object(analytics_server, '_clear_forecast_observations') as clear, \
                    self.assertRaisesRegex(RuntimeError, 'model_rollback_commit_failed'):
                analytics_server._rollback_forecast_model('DataForgeDailyRevenue', 7, 8)
            clear.assert_not_called()
            self.assertEqual(json.loads(manifest_path.read_text()), previous)
            self.assertEqual(client.set_registered_model_alias.call_args_list[-1].args,
                             ('DataForgeDailyRevenue', 'champion', '8'))

    def test_rollback_alias_compensation_mismatch_reports_unknown_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary).resolve() / 'artifacts'
            model_artifacts = artifacts / 'artifacts'
            model_artifacts.mkdir(parents=True)
            manifest_path = model_artifacts / 'forecast_model.json'
            previous = {'model_name': 'DataForgeDailyRevenue', 'model_version': 8,
                        'tracking_uri': 'sqlite:///synthetic-mlflow.db'}
            manifest_path.write_text(json.dumps(previous))
            self.write_rollback_candidate(manifest_path)
            client = MagicMock()
            client.get_model_version.return_value.version = '7'
            client.get_model_version.return_value.source = 'runs:/synthetic-run-7/model'
            client.get_model_version.return_value.run_id = 'synthetic-run-7'
            client.get_model_version_by_alias.side_effect = [
                SimpleNamespace(version='8'), SimpleNamespace(version='7')]
            client.get_run.return_value.data.metrics = {}
            with patch.object(analytics_server, '__file__', str(artifacts / 'analytics_server.py')), \
                    patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('mlflow.sklearn.load_model', return_value=MagicMock()), \
                    patch.object(analytics_server, '_clear_forecast_observations',
                                 side_effect=RuntimeError('synthetic monitor failure')), \
                    self.assertRaises(analytics_server.ModelRollbackCommitError) as raised:
                analytics_server._rollback_forecast_model('DataForgeDailyRevenue', 7, 8)
            self.assertEqual(raised.exception.outcome, 'unknown')
            self.assertEqual(raised.exception.compensation_failures, ('alias_restore_failed',))
            self.assertEqual(str(raised.exception), 'model_rollback_state_unknown')
            self.assertEqual(json.loads(manifest_path.read_text()), previous)
            self.assertEqual(client.set_registered_model_alias.call_args_list[-1].args,
                             ('DataForgeDailyRevenue', 'champion', '8'))

    def _candidate_for_promotion(self, artifacts: Path) -> Path:
        candidate_path = artifacts / 'candidates' / 'candidate.json'
        candidate_path.parent.mkdir(parents=True)
        candidate_path.write_text(json.dumps({
            'artifacts_dir': str(artifacts),
            'candidate_path': str(candidate_path.resolve()),
            'promotion_status': 'pending_approval',
            'model_name': 'DataForgeDailyRevenue',
            'model_version': 9,
            'run_id': 'synthetic-run-9',
            'tracking_uri': 'sqlite:///synthetic-mlflow.db',
            'feature_version': 'daily-revenue-lag-v1',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'train_end': '2026-11-20', 'test_start': '2026-11-21',
            'last_observed_date': '2026-12-20',
            'metrics': {'baseline_wape': 0.4, 'candidate_wape': 0.3},
        }))
        return candidate_path

    def test_promotion_rejects_unservable_feature_or_temporal_contract_before_lock(self):
        invalid_updates = (
            {'feature_version': 'unknown-v2'},
            {'features': ['day_index', 'day_of_week', 'lag_14', 'weekly_delta']},
            {'test_start': '2026-11-22'},
            {'last_observed_date': '2026-11-19'},
        )
        for updates in invalid_updates:
            with self.subTest(updates=updates), tempfile.TemporaryDirectory() as temporary:
                artifacts = Path(temporary)
                candidate_path = self._candidate_for_promotion(artifacts)
                candidate = json.loads(candidate_path.read_text())
                candidate.update(updates)
                candidate_path.write_text(json.dumps(candidate))
                with self.assertRaisesRegex(ValueError, 'candidate_feature_contract_mismatch'):
                    retraining.promote_candidate(candidate_path, 'synthetic-reviewer')
                self.assertFalse((artifacts / '.promotion.lock').exists())
                self.assertFalse((artifacts / 'forecast_model.json').exists())

    def test_approved_promotion_requires_an_expected_alias_revision(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            result = retraining.promote_candidate(candidate_path, 'synthetic-reviewer')
            self.assertEqual(result['status'], 'alias_revision_required')
            self.assertFalse((artifacts / '.promotion.lock').exists())
            self.assertFalse((artifacts / 'forecast_model.json').exists())

    def test_stale_expected_alias_revision_fails_closed_before_model_mutation(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'
            client.get_model_version_by_alias.return_value.version = '8'
            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client):
                result = retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias='7')
            self.assertEqual(result, {
                'status': 'alias_revision_conflict',
                'candidate_version': 9,
                'expected_current_alias': '7',
                'current_alias': '8',
            })
            client.set_registered_model_alias.assert_not_called()
            client.set_model_version_tag.assert_not_called()
            self.assertFalse((artifacts / 'forecast_model.json').exists())
            self.assertFalse((artifacts / 'model_promotion_audit.jsonl').exists())

    def test_matching_expected_alias_revision_promotes_candidate(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            report_ref = f'sha256:{hashlib.sha256(candidate_path.read_bytes()).hexdigest()}'
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'
            client.get_model_version_by_alias.side_effect = [
                SimpleNamespace(version='8'), SimpleNamespace(version='9')]
            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client):
                result = retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias='8',
                    acceptance_report_ref=report_ref)
            self.assertEqual(result['status'], 'promoted')
            self.assertEqual(result['audit_status'], 'recorded')
            self.assertEqual(result['previous_version'], '8')
            client.set_registered_model_alias.assert_called_once_with(
                'DataForgeDailyRevenue', 'champion', '9')
            self.assertTrue((artifacts / 'forecast_model.json').is_file())
            promoted = json.loads((artifacts / 'forecast_model.json').read_text())
            self.assertEqual(promoted['promotion_expected_alias'], '8')
            self.assertEqual(promoted['acceptance_report_ref'], report_ref)
            audit = (artifacts / 'model_promotion_audit.jsonl').read_text().splitlines()
            self.assertEqual(len(audit), 1)
            self.assertEqual(json.loads(audit[0])['expected_current_alias'], '8')
            self.assertEqual(json.loads(audit[0])['acceptance_report_ref'], report_ref)

    def test_acceptance_report_digest_mismatch_fails_before_registry_access(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            client = MagicMock()
            with patch('mlflow.tracking.MlflowClient', return_value=client), \
                    self.assertRaisesRegex(ValueError, 'acceptance_report_mismatch'):
                retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias='8',
                    acceptance_report_ref=f'sha256:{"0" * 64}')
            client.get_model_version.assert_not_called()
            self.assertFalse((artifacts / 'forecast_model.json').exists())
            self.assertFalse((artifacts / 'model_promotion_audit.jsonl').exists())

    def test_acceptance_report_change_while_reading_registry_fails_before_alias_mutation(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            report_ref = f'sha256:{hashlib.sha256(candidate_path.read_bytes()).hexdigest()}'
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'

            def mutate_candidate(_model_name, _alias):
                candidate_path.write_text('changed after report was reviewed')
                return SimpleNamespace(version='8')

            client.get_model_version_by_alias.side_effect = mutate_candidate
            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    self.assertRaisesRegex(ValueError, 'acceptance_report_mismatch'):
                retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias='8',
                    acceptance_report_ref=report_ref)
            client.set_registered_model_alias.assert_not_called()
            client.set_model_version_tag.assert_not_called()
            self.assertFalse((artifacts / 'forecast_model.json').exists())

    def test_acceptance_report_change_during_precommit_snapshot_fails_closed(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            report_ref = f'sha256:{hashlib.sha256(candidate_path.read_bytes()).hexdigest()}'
            manifest_path = artifacts / 'forecast_model.json'
            manifest_path.write_text('{"model_version":8}')
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'
            client.get_model_version_by_alias.side_effect = [
                SimpleNamespace(version='8'), SimpleNamespace(version='9')]
            original_read_bytes = Path.read_bytes

            def mutate_after_revision_check(*args):
                path = args[-1]
                if path.name == 'forecast_model.json':
                    candidate_path.write_text('changed after digest recheck')
                return original_read_bytes(path)

            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch.object(Path, 'read_bytes', autospec=True,
                                 side_effect=mutate_after_revision_check), \
                    self.assertRaisesRegex(ValueError, 'acceptance_report_mismatch'):
                retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias='8',
                    acceptance_report_ref=report_ref)
            client.set_registered_model_alias.assert_not_called()
            client.set_model_version_tag.assert_not_called()

    def test_audit_write_failure_reports_promoted_state_without_false_exception(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'
            client.get_model_version_by_alias.side_effect = [
                SimpleNamespace(version='8'), SimpleNamespace(version='9')]
            original_open = Path.open

            def fail_only_audit_open(path, *args, **kwargs):
                if path.name == 'model_promotion_audit.jsonl':
                    raise OSError('synthetic audit storage failure')
                return original_open(path, *args, **kwargs)

            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch.object(Path, 'open', autospec=True, side_effect=fail_only_audit_open):
                result = retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias='8')
            self.assertEqual(result['status'], 'promoted')
            self.assertEqual(result['audit_status'], 'write_failed')
            client.set_registered_model_alias.assert_called_once_with(
                'DataForgeDailyRevenue', 'champion', '9')
            self.assertEqual(json.loads((artifacts / 'forecast_model.json').read_text())[
                             'promotion_status'], 'promoted')
            self.assertEqual(json.loads(candidate_path.read_text())['promotion_status'], 'promoted')
            self.assertFalse((artifacts / 'model_promotion_audit.jsonl').exists())

    def test_promotion_alias_commit_readback_mismatch_compensates_and_fails(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'
            client.get_model_version_by_alias.side_effect = [
                SimpleNamespace(version='8'), SimpleNamespace(version='10'),
                SimpleNamespace(version='8')]
            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client):
                with self.assertRaisesRegex(RuntimeError, 'promotion_commit_failed'):
                    retraining.promote_candidate(
                        candidate_path, 'synthetic-reviewer', expected_current_alias='8')
            self.assertEqual(client.set_registered_model_alias.call_args_list, [
                unittest.mock.call('DataForgeDailyRevenue', 'champion', '9'),
                unittest.mock.call('DataForgeDailyRevenue', 'champion', '8'),
            ])
            self.assertFalse((artifacts / 'forecast_model.json').exists())
            self.assertFalse((artifacts / 'model_promotion_audit.jsonl').exists())

    def test_candidate_manifest_failure_restores_alias_and_both_artifacts(self):
        from mlflow.exceptions import MlflowException
        from mlflow.protos import databricks_pb2

        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            manifest_path = artifacts / 'forecast_model.json'
            original_manifest = b'{"promotion_status":"previous"}\n'
            original_candidate = candidate_path.read_bytes()
            manifest_path.write_bytes(original_manifest)
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'
            client.get_model_version.return_value.tags = {
                'promotion.approved_by': 'previous-reviewer',
                'promotion.approved_at': 'previous-time',
                'promotion.gate': 'previous-gate',
            }
            client.get_model_version_by_alias.side_effect = MlflowException(
                'alias champion not found', error_code=databricks_pb2.INVALID_PARAMETER_VALUE)
            atomic_json = retraining._atomic_json

            def fail_candidate_manifest(path, payload):
                if path.name == 'candidate.json':
                    raise OSError('synthetic candidate artifact failure')
                atomic_json(path, payload)

            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch.object(retraining, '_atomic_json', side_effect=fail_candidate_manifest), \
                    self.assertRaisesRegex(RuntimeError, 'promotion_commit_failed'):
                retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias=None)
            self.assertEqual(manifest_path.read_bytes(), original_manifest)
            self.assertEqual(candidate_path.read_bytes(), original_candidate)
            client.delete_registered_model_alias.assert_called_once_with(
                'DataForgeDailyRevenue', 'champion')
            self.assertEqual(client.set_model_version_tag.call_args_list[-3].args[-2:],
                             ('promotion.gate', 'previous-gate'))
            self.assertEqual(client.set_model_version_tag.call_args_list[-2].args[-2:],
                             ('promotion.approved_at', 'previous-time'))
            self.assertEqual(client.set_model_version_tag.call_args_list[-1].args[-2:],
                             ('promotion.approved_by', 'previous-reviewer'))
            self.assertFalse((artifacts / 'model_promotion_audit.jsonl').exists())

    def test_promotion_alias_restore_readback_mismatch_reports_unknown(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            manifest_path = artifacts / 'forecast_model.json'
            original_manifest = b'{"promotion_status":"previous"}\n'
            original_candidate = candidate_path.read_bytes()
            manifest_path.write_bytes(original_manifest)
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'
            client.get_model_version.return_value.tags = {}
            client.get_model_version_by_alias.side_effect = [
                SimpleNamespace(version='8'), SimpleNamespace(version='9'),
                SimpleNamespace(version='7')]
            atomic_json = retraining._atomic_json

            def fail_candidate_manifest(path, payload):
                if path.name == 'candidate.json':
                    raise OSError('synthetic candidate artifact failure')
                atomic_json(path, payload)

            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch.object(retraining, '_atomic_json', side_effect=fail_candidate_manifest), \
                    self.assertRaises(retraining.PromotionCommitError) as raised:
                retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias='8')
            self.assertEqual(raised.exception.outcome, 'unknown')
            self.assertEqual(raised.exception.compensation_failures, ('alias_restore_failed',))
            self.assertEqual(str(raised.exception), 'promotion_state_unknown')
            self.assertEqual(manifest_path.read_bytes(), original_manifest)
            self.assertEqual(candidate_path.read_bytes(), original_candidate)
            self.assertEqual(client.set_registered_model_alias.call_args_list[-1].args,
                             ('DataForgeDailyRevenue', 'champion', '8'))

    def test_failed_alias_compensation_reports_promotion_state_unknown(self):
        import contextlib
        import io
        from mlflow.exceptions import MlflowException
        from mlflow.protos import databricks_pb2
        from scripts import promote_forecast_candidate

        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = self._candidate_for_promotion(artifacts)
            manifest_path = artifacts / 'forecast_model.json'
            original_candidate = candidate_path.read_bytes()
            client = MagicMock()
            client.get_model_version.return_value.run_id = 'synthetic-run-9'
            client.get_model_version.return_value.tags = {}
            client.get_model_version_by_alias.side_effect = MlflowException(
                'alias champion not found', error_code=databricks_pb2.INVALID_PARAMETER_VALUE)
            client.delete_registered_model_alias.side_effect = OSError(
                'synthetic alias service unavailable')
            atomic_json = retraining._atomic_json

            def fail_candidate_manifest(path, payload):
                if path.name == 'candidate.json':
                    raise OSError('synthetic candidate artifact failure')
                atomic_json(path, payload)

            with patch('mlflow.set_tracking_uri'), \
                    patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch.object(retraining, '_atomic_json', side_effect=fail_candidate_manifest), \
                    self.assertRaises(retraining.PromotionCommitError) as raised:
                retraining.promote_candidate(
                    candidate_path, 'synthetic-reviewer', expected_current_alias=None)
            self.assertEqual(raised.exception.outcome, 'unknown')
            self.assertEqual(raised.exception.compensation_failures, ('alias_restore_failed',))
            self.assertEqual(str(raised.exception), 'promotion_state_unknown')
            self.assertFalse(manifest_path.exists())
            self.assertEqual(candidate_path.read_bytes(), original_candidate)
            self.assertEqual(client.set_registered_model_alias.call_args_list[0].args,
                             ('DataForgeDailyRevenue', 'champion', '9'))

            output = io.StringIO()
            arguments = promote_forecast_candidate.argparse.Namespace(
                candidate=candidate_path, approved_by='synthetic-reviewer',
                expected_current_alias='none')
            with patch.object(promote_forecast_candidate.argparse.ArgumentParser,
                              'parse_args', return_value=arguments), \
                    patch.object(promote_forecast_candidate, 'promote_candidate',
                                 side_effect=raised.exception), \
                    contextlib.redirect_stdout(output):
                exit_code = promote_forecast_candidate.main()
            self.assertEqual(exit_code, 2)
            self.assertEqual(json.loads(output.getvalue()), {
                'status': 'unknown', 'reason': 'promotion_state_unknown',
                'compensation_failures': ['alias_restore_failed'],
            })

    def test_candidate_that_beats_baseline_still_waits_for_explicit_approval(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = artifacts / 'candidates' / 'candidate.json'
            candidate_path.parent.mkdir()
            candidate_path.write_text(json.dumps({
                'artifacts_dir': str(artifacts),
                'candidate_path': str(candidate_path.resolve()),
                'promotion_status': 'pending_approval',
                'model_version': 7,
                'metrics': {'baseline_wape': 0.4, 'candidate_wape': 0.3},
            }))
            for approver in (None, '', '   '):
                with self.subTest(approver=approver):
                    result = retraining.promote_candidate(candidate_path, approver)
                    self.assertEqual(result['status'], 'awaiting_approval')
                    self.assertFalse((artifacts / '.promotion.lock').exists())
                    self.assertFalse((artifacts / 'forecast_model.json').exists())

    def test_approver_identity_rejects_unicode_control_characters(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = artifacts / 'candidates' / 'candidate.json'
            candidate_path.parent.mkdir()
            candidate_path.write_text(json.dumps({
                'artifacts_dir': str(artifacts),
                'candidate_path': str(candidate_path.resolve()),
                'promotion_status': 'pending_approval',
                'model_version': 7,
                'metrics': {'baseline_wape': 0.4, 'candidate_wape': 0.3},
            }))
            for approver in ('reviewer\x7fexample.test', 'reviewer\x85example.test'):
                with self.subTest(approver=repr(approver)):
                    with self.assertRaisesRegex(ValueError, 'invalid_approver_identity'):
                        retraining.promote_candidate(candidate_path, approver)
                    self.assertFalse((artifacts / '.promotion.lock').exists())
                    self.assertFalse((artifacts / 'forecast_model.json').exists())

    def test_invalid_promotion_metric_blocks_before_lock_or_mlflow(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            candidate_path = artifacts / 'candidates' / 'candidate.json'
            candidate_path.parent.mkdir()
            candidate_path.write_text(json.dumps({
                'artifacts_dir': str(artifacts),
                'candidate_path': str(candidate_path.resolve()),
                'promotion_status': 'pending_approval',
                'model_version': 7,
                'metrics': {'baseline_wape': 0.4, 'candidate_wape': float('nan')},
            }))
            result = retraining.promote_candidate(candidate_path, 'reviewer@example.test')
            self.assertEqual(result['status'], 'blocked_metric_gate')
            self.assertFalse((artifacts / '.promotion.lock').exists())
            self.assertFalse((artifacts / 'forecast_model.json').exists())

    def test_promotion_metric_gate_requires_finite_non_negative_numeric_wape(self):
        self.assertTrue(retraining._candidate_wape_passes(
            {'baseline_wape': 0.4, 'candidate_wape': 0.3}))
        for metrics in (
                {'baseline_wape': 0.4, 'candidate_wape': 0.4},
                {'baseline_wape': 0.4, 'candidate_wape': 0.5},
                {'baseline_wape': float('nan'), 'candidate_wape': 0.1},
                {'baseline_wape': 0.4, 'candidate_wape': float('nan')},
                {'baseline_wape': float('inf'), 'candidate_wape': 0.1},
                {'baseline_wape': 0.4, 'candidate_wape': float('inf')},
                {'baseline_wape': True, 'candidate_wape': 0.1},
                {'baseline_wape': 0.4, 'candidate_wape': False},
                {'baseline_wape': -0.1, 'candidate_wape': 0.0},
                {'baseline_wape': 0.4, 'candidate_wape': -0.1},
                {'baseline_wape': 10 ** 400, 'candidate_wape': 0},
        ):
            with self.subTest(metrics=metrics):
                self.assertFalse(retraining._candidate_wape_passes(metrics))
        self.assertFalse(retraining._candidate_wape_passes([]))

    def test_no_drift_does_not_train(self):
        frame = pd.DataFrame({'event_date': pd.date_range('2026-01-01', periods=40),
                              'revenue_cents': range(40)})
        with patch.object(retraining, '_train_forecast_candidate') as trainer:
            result = retraining.run_candidate_retraining('stable', frame, Path('/tmp/not-used'))
        trainer.assert_not_called()
        self.assertEqual(result['status'], 'skipped_no_drift')

    def test_drift_without_sufficient_labels_does_not_train(self):
        frame = pd.DataFrame({'event_date': pd.date_range('2026-01-01', periods=29),
                              'revenue_cents': range(29)})
        with patch.object(retraining, '_train_forecast_candidate') as trainer:
            result = retraining.run_candidate_retraining('drift', frame, Path('/tmp/not-used'))
        trainer.assert_not_called()
        self.assertEqual(result['status'], 'skipped_insufficient_labels')

    def test_drift_and_sufficient_labels_register_candidate_only(self):
        frame = pd.DataFrame({'event_date': pd.date_range('2026-01-01', periods=30),
                              'revenue_cents': range(30)})
        expected = {'promotion_status': 'pending_approval', 'candidate_path': '/tmp/candidate.json'}
        with patch.object(retraining, '_train_forecast_candidate', return_value=expected) as trainer:
            result = retraining.run_candidate_retraining('drift', frame, Path('/tmp/artifacts'))
        trainer.assert_called_once_with(frame, Path('/tmp/artifacts'))
        self.assertEqual(result['status'], 'pending_approval')
        self.assertEqual(result['candidate'], expected)

    def test_weekly_mage_trigger_is_active_and_does_not_autostart(self):
        triggers = get_triggers_by_pipeline('forecast_retraining', repo_path=str(ROOT))
        self.assertEqual(len(triggers), 1)
        self.assertEqual(triggers[0].schedule_interval, '0 3 * * 1')
        self.assertEqual(triggers[0].status.value, 'active')
        self.assertFalse(triggers[0].settings['create_initial_pipeline_run'])
        self.assertTrue(triggers[0].settings['skip_if_previous_running'])


if __name__ == '__main__':
    unittest.main()
