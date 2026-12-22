import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
from sklearn.linear_model import LinearRegression

from scripts.export_forecast_release import export_release


class ForecastReleaseExportTests(unittest.TestCase):
    def fixture(self, directory):
        manifest_path = Path(directory) / 'forecast_model.json'
        output = Path(directory) / 'release.json'
        manifest = {
            'promotion_status': 'promoted',
            'promotion_approved_by': 'synthetic-operator',
            'promotion_approved_at': '2026-12-22T00:00:00Z',
            'tracking_uri': 'sqlite:///synthetic.db',
            'run_id': 'synthetic-run',
            'model_name': 'DataForgeDailyRevenue',
            'model_version': 3,
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'feature_version': 'daily-revenue-lag-v1',
            'last_observed_date': '2026-12-20',
            'next_day_index': 210,
        }
        manifest_path.write_text(json.dumps(manifest))
        model = LinearRegression().fit(
            pd.DataFrame([[1, 0, 100, 10], [2, 1, 200, 20]],
                         columns=manifest['features']), [101, 202])
        client = MagicMock()
        client.get_model_version_by_alias.return_value = Mock(
            run_id='synthetic-run', version='3', tags={
                'promotion.approved_by': 'synthetic-operator',
                'promotion.approved_at': '2026-12-22T00:00:00Z',
            })
        client.get_run.return_value.data.metrics = {
            'candidate_wape': 0.1, 'baseline_wape': 0.2,
        }
        return manifest_path, output, manifest, model, client

    def test_exports_only_minimal_approved_bundle_with_digest(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest_path, output, manifest, model, client = self.fixture(directory)
            with patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('scripts.export_forecast_release._load_verified_forecast_model',
                          return_value=model):
                digest = export_release(manifest_path, output)

            data = output.read_bytes()
            bundle = json.loads(data)
            self.assertEqual(digest, hashlib.sha256(data).hexdigest())
            self.assertEqual(bundle['run_id'], manifest['run_id'])
            self.assertEqual(bundle['model_version'], manifest['model_version'])
            self.assertEqual(bundle['features'], manifest['features'])
            self.assertEqual(bundle['feature_version'], manifest['feature_version'])
            self.assertEqual(bundle['weights'], model.coef_.tolist())
            self.assertEqual(bundle['intercept'], float(model.intercept_))
            self.assertNotIn('tracking_uri', bundle)
            self.assertNotIn('promotion_approved_by', bundle)
            client.get_model_version_by_alias.assert_called_once_with(
                'DataForgeDailyRevenue', 'champion')

    def test_unapproved_manifest_fails_before_registry_lookup_or_file_creation(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest_path, output, _manifest, _model, client = self.fixture(directory)
            manifest = json.loads(manifest_path.read_text())
            manifest['promotion_status'] = 'candidate'
            manifest_path.write_text(json.dumps(manifest))
            with patch('mlflow.tracking.MlflowClient', return_value=client), \
                    self.assertRaisesRegex(ValueError, 'approval_required'):
                export_release(manifest_path, output)
            client.get_model_version_by_alias.assert_not_called()
            self.assertFalse(output.exists())

    def test_invalid_model_contract_fails_before_registry_lookup(self):
        mutations = (
            {'model_name': 'OtherModel'},
            {'model_version': True},
            {'run_id': '../other-run'},
            {'features': ['lag_7', 'day_index', 'day_of_week', 'weekly_delta']},
            {'feature_version': 'unknown'},
            {'last_observed_date': '2026-12-20T00:00:00Z'},
            {'next_day_index': True},
            {'tracking_uri': ''},
        )
        for mutation in mutations:
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                manifest_path, output, _manifest, _model, client = self.fixture(directory)
                manifest = json.loads(manifest_path.read_text())
                manifest.update(mutation)
                manifest_path.write_text(json.dumps(manifest))
                with self.assertRaisesRegex(ValueError, 'manifest_contract_mismatch'):
                    export_release(manifest_path, output)
                client.get_model_version_by_alias.assert_not_called()
                self.assertFalse(output.exists())

    def test_champion_identity_approval_or_quality_mismatch_fails_before_export(self):
        mutations = (
            lambda client: setattr(client.get_model_version_by_alias.return_value, 'run_id', 'other-run'),
            lambda client: setattr(client.get_model_version_by_alias.return_value, 'version', '4'),
            lambda client: client.get_model_version_by_alias.return_value.tags.update(
                {'promotion.approved_by': 'other-operator'}),
            lambda client: client.get_run.return_value.data.metrics.update(
                {'candidate_wape': 0.2, 'baseline_wape': 0.2}),
        )
        for mutate in mutations:
            with self.subTest(mutation=mutate), tempfile.TemporaryDirectory() as directory:
                manifest_path, output, _manifest, _model, client = self.fixture(directory)
                mutate(client)
                with patch('mlflow.tracking.MlflowClient', return_value=client), \
                        patch('scripts.export_forecast_release._load_verified_forecast_model') as load_model, \
                        self.assertRaisesRegex(ValueError, 'champion_mismatch'):
                    export_release(manifest_path, output)
                load_model.assert_not_called()
                self.assertFalse(output.exists())

    def test_existing_output_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest_path, output, _manifest, model, client = self.fixture(directory)
            output.write_bytes(b'preexisting-user-bytes')
            with patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('scripts.export_forecast_release._load_verified_forecast_model',
                          return_value=model), \
                    self.assertRaises(FileExistsError):
                export_release(manifest_path, output)
            self.assertEqual(output.read_bytes(), b'preexisting-user-bytes')

    def test_failed_atomic_publish_leaves_no_partial_or_temporary_bundle(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest_path, output, _manifest, model, client = self.fixture(directory)
            with patch('mlflow.tracking.MlflowClient', return_value=client), \
                    patch('scripts.export_forecast_release._load_verified_forecast_model',
                          return_value=model), \
                    patch('scripts.export_forecast_release.os.link',
                          side_effect=OSError('synthetic_publish_failure')), \
                    self.assertRaisesRegex(OSError, 'synthetic_publish_failure'):
                export_release(manifest_path, output)
            self.assertFalse(output.exists())
            self.assertEqual(list(Path(directory).glob('.release.json.*.tmp')), [])


if __name__ == '__main__':
    unittest.main()
