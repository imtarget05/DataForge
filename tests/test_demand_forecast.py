"""Temporal and source contracts for the daily ordered-unit candidate."""
from __future__ import annotations

import io
import unittest
from contextlib import redirect_stderr
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

from train_demand_forecast import (
    CUTOFF_POLICY, FEATURES, HORIZON_DAYS, TARGET, TARGET_DEFINITION,
    demand_feature_rows, evaluate_demand, load_demand_mart,
    prepare_demand_frame, synthetic_demand_fixture,
)


class DemandForecastTests(unittest.TestCase):
    def test_fixture_candidate_beats_seasonal_baseline_on_chronological_holdout(self):
        metrics, model, holdout = evaluate_demand(synthetic_demand_fixture())
        self.assertLess(metrics['train_end'], metrics['test_start'])
        self.assertGreaterEqual(metrics['test_rows'], 7)
        self.assertEqual(metrics['test_end'],
                         (date.fromisoformat(metrics['test_start']) +
                          timedelta(days=metrics['test_rows'] - 1)).isoformat())
        self.assertLess(metrics['candidate_wape'], metrics['baseline_wape'])
        self.assertEqual(len(model.predict(holdout[FEATURES])), metrics['test_rows'])

    def test_target_horizon_and_feature_cutoff_contract(self):
        metrics, _, _ = evaluate_demand(synthetic_demand_fixture())
        self.assertEqual(TARGET, 'ordered_units')
        self.assertEqual(TARGET_DEFINITION,
                         'gross_ordered_units_per_product_utc_day')
        self.assertEqual(HORIZON_DAYS, 1)
        self.assertEqual(CUTOFF_POLICY,
                         'features_use_complete_days_before_target_date')
        self.assertLess(metrics['train_end'], metrics['test_start'])
        self.assertLessEqual(metrics['test_start'], metrics['test_end'])

    def test_feature_row_uses_only_past_labels(self):
        original = prepare_demand_frame(synthetic_demand_fixture())
        changed = original.copy()
        changed.loc[changed.index[-1], 'ordered_units'] += 999
        before = demand_feature_rows(original)
        after = demand_feature_rows(changed)
        self.assertEqual(before.iloc[:-1][FEATURES].to_dict('records'),
                         after.iloc[:-1][FEATURES].to_dict('records'))
        self.assertEqual(before.iloc[-1][FEATURES].to_dict(),
                         after.iloc[-1][FEATURES].to_dict())
        self.assertNotEqual(before.iloc[-1].ordered_units, after.iloc[-1].ordered_units)

    def test_rejects_gap_duplicate_multi_product_and_invalid_labels(self):
        original = synthetic_demand_fixture()
        cases = (
            (original.drop(index=10), 'demand_history_has_gaps'),
            (original.assign(date_key=lambda frame: frame.date_key.where(
                frame.index != 10, frame.date_key.iloc[9])), 'duplicate_demand_date'),
            (original.assign(product_key=lambda frame: frame.product_key.where(
                frame.index != 10, 2)), 'demand_requires_one_product'),
            (original.assign(ordered_units=lambda frame: frame.ordered_units.where(
                frame.index != 10, -1)), 'invalid_demand_units'),
            (original.assign(ordered_units=lambda frame: frame.ordered_units.astype(object).where(
                frame.index != 10, True)), 'invalid_demand_units'),
            (original.assign(date_key=lambda frame: frame.date_key.astype(object).where(
                frame.index != 10, datetime(2026, 1, 11, tzinfo=timezone.utc))),
             'invalid_demand_date'),
        )
        for frame, code in cases:
            with self.subTest(code=code), self.assertRaisesRegex(ValueError, code):
                prepare_demand_frame(frame)

    def test_requires_enough_days_and_nonzero_holdout_target(self):
        with self.assertRaisesRegex(ValueError, 'insufficient_demand_history'):
            prepare_demand_frame(synthetic_demand_fixture(days=59))
        zero = synthetic_demand_fixture().assign(ordered_units=0)
        with self.assertRaisesRegex(ValueError, 'WAPE'):
            evaluate_demand(zero)

    def test_reader_uses_bound_product_and_closes_read_only_connection(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [(date(2026, 1, 1), 7, 21)]
        with patch('psycopg2.connect', return_value=connection) as connect:
            rows = load_demand_mart('postgresql://synthetic-unused', 7)
        connect.assert_called_once_with('postgresql://synthetic-unused')
        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertEqual(statements[0], 'SET TRANSACTION READ ONLY')
        self.assertIn('current_mart_demand_daily', statements[-1])
        self.assertEqual(cursor.execute.call_args_list[-1].args[1], (7,))
        self.assertEqual(rows.ordered_units.tolist(), [21])
        connection.close.assert_called_once_with()

    def test_reader_rejects_invalid_product_before_connection(self):
        for product_key in (0, -1, True, '7'):
            with self.subTest(product_key=product_key), \
                    patch('psycopg2.connect') as connect, \
                    self.assertRaisesRegex(ValueError, 'invalid_demand_source'):
                load_demand_mart('postgresql://synthetic-unused', product_key)
            connect.assert_not_called()

    def test_database_cli_requires_product_key_before_read(self):
        from train_demand_forecast import main
        with patch('sys.argv', ['train_demand_forecast', '--database-url',
                                'postgresql://synthetic-unused', '--artifacts-dir',
                                '/unused-demand-artifacts']), \
                patch('train_demand_forecast.load_demand_mart') as reader, \
                self.assertRaises(SystemExit) as raised, \
                redirect_stderr(io.StringIO()):
            main()
        self.assertEqual(raised.exception.code, 2)
        reader.assert_not_called()

    def test_csv_cli_rejects_mismatched_product_key_before_training(self):
        from train_demand_forecast import main
        with TemporaryDirectory(prefix='dataforge-demand-cli-') as directory:
            csv_path = Path(directory) / 'demand.csv'
            synthetic_demand_fixture(product_key=7).to_csv(csv_path, index=False)
            with patch('sys.argv', ['train_demand_forecast', '--input', str(csv_path),
                                    '--product-key', '8', '--artifacts-dir',
                                    str(Path(directory) / 'artifacts')]), \
                    patch('train_demand_forecast.train_candidate') as train, \
                    self.assertRaises(SystemExit) as raised, \
                    redirect_stderr(io.StringIO()):
                main()
            self.assertEqual(raised.exception.code, 2)
            train.assert_not_called()

    def test_underperforming_candidate_is_rejected_before_mlflow_registration(self):
        from train_demand_forecast import train_candidate
        metrics = {'baseline_wape': 0.1, 'candidate_wape': 0.2}
        with patch('train_demand_forecast.evaluate_demand', return_value=(metrics, None, None)), \
                patch('train_demand_forecast.prepare_demand_frame',
                      return_value=synthetic_demand_fixture()), \
                self.assertRaisesRegex(RuntimeError, 'did_not_beat_baseline'):
            train_candidate(synthetic_demand_fixture(), Path('/unused-demand-artifacts'),
                            source='synthetic_fixture')


if __name__ == '__main__':
    unittest.main()
