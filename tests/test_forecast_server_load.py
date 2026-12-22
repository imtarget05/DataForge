import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from infra.forecast.server import load


class ForecastServerLoadTests(unittest.TestCase):
    def bundle(self):
        return {
            'model_name': 'DataForgeDailyRevenue', 'model_version': 3,
            'run_id': 'synthetic-run',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'feature_version': 'daily-revenue-lag-v1',
            'last_observed_date': '2026-12-20', 'next_day_index': 210,
            'weights': [0.1, 0.2, 0.3, 0.4], 'intercept': 2.0,
        }

    def load_with(self, bundle, *, expected_digest=None, run_id='synthetic-run'):
        raw = json.dumps(bundle).encode()
        with tempfile.TemporaryDirectory() as directory:
            model_path = Path(directory) / 'model.json'
            model_path.write_bytes(raw)
            env = {
                'MODEL_FILE': str(model_path),
                'MODEL_SHA256': expected_digest or hashlib.sha256(raw).hexdigest(),
                'MODEL_VERSION': '3',
                'MODEL_RUN_ID': run_id,
            }
            with patch.dict('os.environ', env, clear=False):
                return load()

    def test_loads_only_matching_digest_and_model_identity(self):
        model = self.load_with(self.bundle())
        self.assertEqual(model['target'].isoformat(), '2026-12-21')

    def test_digest_mismatch_fails_closed(self):
        with self.assertRaisesRegex(ValueError, 'digest'):
            self.load_with(self.bundle(), expected_digest='0' * 64)

    def test_digest_valid_but_invalid_contract_fails_closed(self):
        invalid = (
            {'model_version': True},
            {'run_id': '../other-run'},
            {'features': ['lag_7', 'day_index', 'day_of_week', 'weekly_delta']},
            {'next_day_index': True},
            {'weights': [0.1, 0.2, float('nan'), 0.4]},
            {'intercept': True},
            {'last_observed_date': '2026-12-20T00:00:00Z'},
        )
        for mutation in invalid:
            with self.subTest(mutation=mutation):
                bundle = {**self.bundle(), **mutation}
                with self.assertRaisesRegex(ValueError, 'contract'):
                    self.load_with(bundle)


if __name__ == '__main__':
    unittest.main()
