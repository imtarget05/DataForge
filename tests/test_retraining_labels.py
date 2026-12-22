import os
import contextlib
import io
import json
import unittest
from datetime import date, timedelta
from unittest.mock import MagicMock, patch

import pandas as pd

from data_loaders.load_retraining_history import load_retraining_history


class RetrainingLabelLoaderTests(unittest.TestCase):
    def test_mage_e2e_refuses_missing_or_shared_synthetic_warehouse(self):
        from scripts import e2e_mage_retraining_pipeline

        cases = (
            ({'DATAFORGE_E2E_SYNTHETIC_DATABASE_URL': '',
              'DATAFORGE_DATABASE_URL': 'configured-source-url'},
             'dedicated_synthetic_warehouse_required'),
            ({'DATAFORGE_E2E_SYNTHETIC_DATABASE_URL': 'configured-source-url',
              'DATAFORGE_DATABASE_URL': 'configured-source-url'},
             'synthetic_warehouse_must_be_distinct'),
        )
        for environment, reason in cases:
            output = io.StringIO()
            with self.subTest(reason=reason), \
                    patch.dict(os.environ, environment, clear=False), \
                    patch.object(e2e_mage_retraining_pipeline, 'ThreadingHTTPServer') as server, \
                    contextlib.redirect_stdout(output):
                status = e2e_mage_retraining_pipeline.main()
            self.assertEqual(status, 2)
            self.assertEqual(json.loads(output.getvalue())['reason'], reason)
            server.assert_not_called()

    def run_loader(self, rows):
        connection = MagicMock()
        database = connection.__enter__.return_value
        cursor = database.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = rows
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'synthetic-postgres'}, clear=False), \
                patch('psycopg2.connect', return_value=connection) as connect:
            frame = load_retraining_history()
        connect.assert_called_once_with('synthetic-postgres')
        database.set_session.assert_called_once_with(
            isolation_level='REPEATABLE READ', readonly=True)
        query, parameters = cursor.execute.call_args.args
        self.assertIn('FROM public.gold_daily_revenue', query)
        self.assertIn('WHERE currency_code=%s', query)
        self.assertEqual(parameters, ('USD',))
        return frame

    def test_loader_reads_a_contiguous_daily_gold_series(self):
        start = date(2026, 1, 1)
        rows = [(start + timedelta(days=index), index * 100) for index in range(35)]
        frame = self.run_loader(rows)
        self.assertEqual(len(frame), 35)
        self.assertEqual(set(frame.currency_code), {'USD'})
        self.assertEqual(frame.revenue_cents.tolist(), [index * 100 for index in range(35)])
        self.assertTrue(frame.event_date.diff().dropna().eq(pd.Timedelta(days=1)).all())

    def test_loader_rejects_gaps_duplicates_and_negative_labels(self):
        start = date(2026, 1, 1)
        cases = (
            ([(start, 100), (start + timedelta(days=2), 200)],
             'forecast_label_dates_not_contiguous'),
            ([(start, 100), (start, 200)], 'forecast_label_dates_not_unique'),
            ([(start, -1)], 'forecast_label_revenue_invalid'),
        )
        for rows, error in cases:
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                self.run_loader(rows)

    def test_loader_rejects_null_dates_and_non_finite_revenue_labels(self):
        start = date(2026, 1, 1)
        cases = (
            ([(None, 100)], 'forecast_label_dates_invalid'),
            ([(start, None)], 'forecast_label_revenue_invalid'),
            ([(start, float('nan'))], 'forecast_label_revenue_invalid'),
            ([(start, float('inf'))], 'forecast_label_revenue_invalid'),
        )
        for rows, error in cases:
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                self.run_loader(rows)

    def test_loader_requires_database_and_rejects_unsupported_currency(self):
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': ''}, clear=False), \
                patch('psycopg2.connect') as connect, \
                self.assertRaisesRegex(RuntimeError, 'DATAFORGE_DATABASE_URL'):
            load_retraining_history()
        connect.assert_not_called()
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'synthetic-postgres',
                                     'DATAFORGE_FORECAST_CURRENCY_CODE': 'EUR'}, clear=False), \
                patch('psycopg2.connect') as connect, \
                self.assertRaisesRegex(ValueError, 'forecast_retraining_currency_not_supported'):
            load_retraining_history()
        connect.assert_not_called()


if __name__ == '__main__':
    unittest.main()
