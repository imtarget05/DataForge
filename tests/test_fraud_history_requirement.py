import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import analytics_server
import pandas as pd
import train_fraud_model
from train_fraud_model import (
    _chronological_train_test_split,
    _validate_synthetic_feature_snapshots,
    _validate_synthetic_source,
)


class FraudHistoryRequirementTests(unittest.TestCase):
    def test_synthetic_source_requires_finite_non_negative_integral_features(self):
        source = pd.DataFrame({
            'event_time': pd.date_range('2026-01-01', periods=200, freq='h', tz='UTC'),
            'amount_cents': [100] * 200,
            'event_age_days': [10] * 200,
            'is_fraud': [0] * 180 + [1] * 20,
        })
        normalized = _validate_synthetic_source(source)
        self.assertEqual(str(normalized.amount_cents.dtype), 'int64')
        self.assertEqual(str(normalized.event_age_days.dtype), 'int64')
        self.assertEqual(str(normalized.event_time.dtype), 'datetime64[ns, UTC]')
        for column, value in (('amount_cents', float('nan')),
                              ('amount_cents', -1),
                              ('amount_cents', 100.5),
                              ('amount_cents', 10**12 + 1),
                              ('event_age_days', float('inf')),
                              ('event_age_days', -1),
                              ('event_age_days', 1.5),
                              ('event_age_days', 10**10)):
            malformed = source.copy()
            malformed[column] = malformed[column].astype(object)
            malformed.loc[0, column] = value
            with self.subTest(column=column, value=value), self.assertRaisesRegex(
                    ValueError, 'synthetic_training_data_invalid'):
                _validate_synthetic_source(malformed)
        for invalid_time in ('not-a-time', pd.Timestamp('2026-01-01'), pd.NaT):
            malformed = source.copy()
            malformed['event_time'] = malformed.event_time.astype(object)
            malformed.loc[0, 'event_time'] = invalid_time
            with self.subTest(invalid_time=invalid_time), self.assertRaisesRegex(
                    ValueError, 'synthetic_training_data_invalid'):
                _validate_synthetic_source(malformed)

    def test_temporal_fraud_split_requires_both_labels_in_each_window(self):
        frame = pd.DataFrame({
            'event_time': pd.date_range('2026-01-01', periods=10, freq='h', tz='UTC'),
            'is_fraud': [0, 0, 0, 0, 0, 0, 0, 0, 1, 1],
        })
        with self.assertRaisesRegex(ValueError, 'fraud_temporal_split_missing_class'):
            _chronological_train_test_split(frame, 0.8)

    def test_temporal_fraud_split_preserves_order_and_class_coverage(self):
        frame = pd.DataFrame({
            'event_time': pd.date_range('2026-01-01', periods=10, freq='h', tz='UTC'),
            'is_fraud': [0, 1, 0, 1, 0, 1, 0, 1, 0, 1],
        })
        train, holdout = _chronological_train_test_split(frame, 0.8)
        self.assertEqual((len(train), len(holdout)), (8, 2))
        self.assertEqual(train.is_fraud.nunique(), 2)
        self.assertEqual(holdout.is_fraud.nunique(), 2)
        self.assertLess(train.event_time.max(), holdout.event_time.min())

    def test_temporal_fraud_split_rejects_non_binary_labels(self):
        frame = pd.DataFrame({
            'event_time': pd.date_range('2026-01-01', periods=4, freq='h', tz='UTC'),
            'is_fraud': [1, 2, 1, 2],
        })
        with self.assertRaisesRegex(ValueError, 'fraud_temporal_split_missing_class'):
            _chronological_train_test_split(frame, 0.5)

    def test_history_model_fails_closed_without_database(self):
        manifest = {'features': ['paid_event_count', 'paid_amount_cents', 'event_age_days']}
        payload = {'amount_cents': 100, 'currency_code': 'USD', 'event_time': '2026-12-21T00:00:00+00:00',
                   'booking_id': 'booking-1', 'event_id': 'event-1'}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.object(analytics_server, 'DATABASE_URL', ''):
                with self.assertRaisesRegex(ValueError, 'booking_history_unavailable'):
                    analytics_server._fraud_model_score(payload, path)

    def test_offline_fraud_training_rejects_mixed_currency_snapshot_before_fit(self):
        mixed_snapshot = {'booking_id': 'synthetic-fraud-00000',
                          'paid_event_count': 2, 'paid_amount_cents': None,
                          'currency_code': None, 'multiple_currencies': True,
                          'event_age_days': 3}
        with patch.object(train_fraud_model, '_validate_synthetic_source',
                          side_effect=lambda source: source), \
                patch.object(train_fraud_model, 'build_feature_dataset_rows',
                             return_value=[mixed_snapshot]), \
                patch.object(train_fraud_model, 'LogisticRegression') as model:
            with tempfile.TemporaryDirectory() as directory:
                input_path = Path(directory) / 'synthetic.csv'
                input_path.write_text(
                    'event_time,amount_cents,event_age_days,is_fraud\n'
                    '2026-01-01T00:00:00+00:00,100,5,0\n')
                with self.assertRaisesRegex(
                        ValueError, 'synthetic_feature_snapshot_currency_invalid'):
                    train_fraud_model.main(input_path, Path(directory) / 'artifacts')
        model.assert_not_called()

    def test_training_snapshots_require_complete_unique_booking_ids(self):
        valid = {'booking_id': 'booking-a', 'paid_event_count': 2,
                 'paid_amount_cents': 100, 'currency_code': 'USD',
                 'multiple_currencies': False, 'event_age_days': 3}
        _validate_synthetic_feature_snapshots([valid], {'booking-a'})
        invalid_cases = (
            ([valid], {'booking-a', 'booking-b'}, 'synthetic_feature_snapshot_parity_failed'),
            ([valid, valid], {'booking-a'}, 'synthetic_feature_snapshot_parity_failed'),
            ([{**valid, 'booking_id': 'unexpected'}], {'booking-a'},
             'synthetic_feature_snapshot_invalid'),
            ([{**valid, 'paid_amount_cents': None}], {'booking-a'},
             'synthetic_feature_snapshot_currency_invalid'),
            ([{**valid, 'multiple_currencies': True}], {'booking-a'},
             'synthetic_feature_snapshot_currency_invalid'),
        )
        for snapshots, expected_ids, error in invalid_cases:
            with self.subTest(error=error, snapshots=snapshots), self.assertRaisesRegex(
                    ValueError, error):
                _validate_synthetic_feature_snapshots(snapshots, expected_ids)


if __name__ == '__main__':
    unittest.main()
