"""Demand manifest must match its target, feature and temporal contract."""
from __future__ import annotations

import unittest

from retraining import _candidate_feature_contract_is_valid
from train_demand_forecast import (CUTOFF_POLICY, FEATURES, FEATURE_VERSION,
                                   HORIZON_DAYS, TARGET, TARGET_DEFINITION)


def valid_candidate() -> dict:
    return {
        'model_name': 'DataForgeDailyDemand',
        'feature_version': FEATURE_VERSION, 'features': FEATURES,
        'target': TARGET, 'target_definition': TARGET_DEFINITION,
        'horizon_days': HORIZON_DAYS, 'cutoff_policy': CUTOFF_POLICY,
        'product_key': 1,
        'metrics': {'train_end': '2026-04-08', 'test_start': '2026-04-09',
                    'test_end': '2026-04-30'},
        'holdout_start': '2026-04-09', 'holdout_end': '2026-04-30',
        'first_observed_date': '2026-01-01',
        'last_observed_date': '2026-04-30',
    }


class DemandPromotionContractTests(unittest.TestCase):
    def test_valid_demand_candidate_contract(self):
        self.assertTrue(_candidate_feature_contract_is_valid(valid_candidate()))

    def test_rejects_target_feature_product_and_temporal_mismatches(self):
        mutations = (
            ('model_name', 'UnknownModel'), ('target', 'revenue_cents'),
            ('feature_version', 'unknown'), ('features', ['lag_7']),
            ('horizon_days', 7), ('product_key', True),
            ('cutoff_policy', 'future_labels'),
            ('holdout_start', '2026-04-08'),
            ('last_observed_date', '2026-05-01'),
        )
        for key, value in mutations:
            with self.subTest(key=key):
                candidate = valid_candidate()
                candidate[key] = value
                self.assertFalse(_candidate_feature_contract_is_valid(candidate))
        candidate = valid_candidate()
        candidate['metrics']['train_end'] = '2026-04-09'
        self.assertFalse(_candidate_feature_contract_is_valid(candidate))


if __name__ == '__main__':
    unittest.main()
