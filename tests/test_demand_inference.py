"""Synthetic request, feature and promoted-manifest contracts for demand serving."""
from __future__ import annotations

import unittest
from datetime import date

from demand_inference import (
    CUTOFF_POLICY, FEATURES, FEATURE_VERSION, HORIZON_DAYS, MODEL_NAME,
    TARGET, TARGET_DEFINITION, demand_serving_features,
    parse_demand_prediction_request, validate_demand_model_manifest,
)
from train_demand_forecast import (
    demand_feature_rows, prepare_demand_frame, synthetic_demand_fixture,
)


def valid_manifest() -> dict:
    return {
        'model_name': MODEL_NAME, 'model_version': 1, 'run_id': 'synthetic-run-1',
        'tracking_uri': 'sqlite:////tmp/synthetic-demand.db',
        'model_uri': 'runs:/synthetic-run-1/model', 'product_key': 1,
        'source': 'synthetic_fixture', 'promotion_status': 'promoted',
        'feature_version': FEATURE_VERSION, 'features': FEATURES,
        'target': TARGET, 'target_definition': TARGET_DEFINITION,
        'horizon_days': HORIZON_DAYS, 'cutoff_policy': CUTOFF_POLICY,
        'first_observed_date': '2026-01-01', 'last_observed_date': '2026-04-30',
        'holdout_start': '2026-04-09', 'holdout_end': '2026-04-30',
        'metrics': {'train_end': '2026-04-08', 'test_start': '2026-04-09',
                    'test_end': '2026-04-30', 'train_rows': 84, 'test_rows': 22,
                    'baseline_wape': 0.03, 'candidate_wape': 0.01},
    }


class DemandInferenceTests(unittest.TestCase):
    def test_request_requires_exact_one_day_product_history_contract(self):
        payload = {
            'product_key': 4, 'date': '2026-05-01',
            'history_start_date': '2026-04-17', 'history_end_date': '2026-04-30',
            'history': list(range(14)),
        }
        self.assertEqual(parse_demand_prediction_request(payload),
                         (4, date(2026, 5, 1), date(2026, 4, 17),
                          date(2026, 4, 30), list(range(14))))

    def test_rejects_ambiguous_dates_horizon_and_noninteger_units(self):
        valid = {'product_key': 4, 'date': '2026-05-01',
                 'history_start_date': '2026-04-17',
                 'history_end_date': '2026-04-30', 'history': list(range(14))}
        cases = (
            ({**valid, 'extra': 1}, 'invalid_demand_prediction_request'),
            ({**valid, 'product_key': True}, 'invalid_demand_product_key'),
            ({**valid, 'date': '2026-05-01T00:00:00Z'}, 'invalid_demand_date'),
            ({**valid, 'date': '2026-05-02'}, 'demand_horizon_mismatch'),
            ({**valid, 'date': '9999-12-31',
              'history_end_date': '9999-12-31'}, 'demand_horizon_mismatch'),
            ({**valid, 'history_start_date': '2026-04-16'},
             'invalid_demand_history_dates'),
            ({**valid, 'history': list(range(13))}, 'invalid_demand_history'),
            ({**valid, 'history': [*range(13), True]}, 'invalid_demand_history'),
            ({**valid, 'history': [*range(13), 1.0]}, 'invalid_demand_history'),
            ({**valid, 'history': [*range(13), -1]}, 'invalid_demand_history'),
        )
        for payload, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                parse_demand_prediction_request(payload)

    def test_serving_features_match_training_lags_and_calendar_index(self):
        features = demand_serving_features(
            list(range(14)), date(2026, 5, 1), date(2026, 1, 1))
        self.assertEqual(features, {
            'day_index': 120, 'day_of_week': 4, 'lag_1': 13,
            'lag_7': 7, 'weekly_delta': 7,
        })

    def test_serving_features_match_training_for_every_synthetic_target_day(self):
        frame = prepare_demand_frame(synthetic_demand_fixture())
        training_features = demand_feature_rows(frame)
        first_observed = frame.date_key.iloc[0]

        for row in training_features.itertuples(index=False):
            target_index = frame.index[frame.date_key == row.date_key][0]
            history = frame.ordered_units.iloc[target_index - 14:target_index].tolist()
            served = demand_serving_features(history, row.date_key, first_observed)
            expected = {feature: int(getattr(row, feature)) for feature in FEATURES}
            with self.subTest(target_date=row.date_key.isoformat()):
                self.assertEqual(served, expected)

    def test_promoted_manifest_contract_is_required(self):
        validate_demand_model_manifest(valid_manifest())

    def test_promoted_manifest_requires_minimum_training_history(self):
        manifest = valid_manifest()
        manifest['first_observed_date'] = '2026-03-03'
        with self.assertRaisesRegex(ValueError, 'demand_model_manifest_invalid'):
            validate_demand_model_manifest(manifest)
        manifest['first_observed_date'] = '2026-03-02'
        manifest['metrics'].update({
            'train_end': '2026-04-20', 'test_start': '2026-04-21',
            'train_rows': 36, 'test_rows': 10,
        })
        manifest['holdout_start'] = '2026-04-21'
        validate_demand_model_manifest(manifest)

    def test_manifest_rejects_split_metrics_inconsistent_with_training_history(self):
        manifest = valid_manifest()
        manifest['first_observed_date'] = '2026-03-02'
        manifest['holdout_start'] = '2026-04-21'
        manifest['metrics'].update({
            'train_end': '2026-04-20', 'test_start': '2026-04-21',
            'train_rows': 84, 'test_rows': 22,
        })
        with self.assertRaisesRegex(ValueError, 'demand_model_manifest_invalid'):
            validate_demand_model_manifest(manifest)

    def test_manifest_rejects_unpromoted_wrong_target_identity_and_temporal_state(self):
        mutations = (
            ('promotion_status', 'pending_approval'),
            ('model_name', 'DataForgeDailyRevenue'),
            ('feature_version', 'unknown'),
            ('features', ['lag_7']),
            ('target', 'revenue_cents'),
            ('target_definition', 'net_bookings'),
            ('horizon_days', 7),
            ('cutoff_policy', 'uses_future_labels'),
            ('model_version', True),
            ('product_key', True),
            ('first_observed_date', '2026-04-09'),
            ('last_observed_date', '2026-04-29'),
        )
        for key, value in mutations:
            with self.subTest(key=key):
                manifest = valid_manifest()
                manifest[key] = value
                with self.assertRaisesRegex(ValueError, 'demand_model_manifest_invalid'):
                    validate_demand_model_manifest(manifest)
        manifest = valid_manifest()
        manifest['metrics']['candidate_wape'] = manifest['metrics']['baseline_wape']
        with self.assertRaisesRegex(ValueError, 'demand_model_manifest_invalid'):
            validate_demand_model_manifest(manifest)


if __name__ == '__main__':
    unittest.main()
