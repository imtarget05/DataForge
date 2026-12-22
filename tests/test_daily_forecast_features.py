import unittest
from datetime import date, datetime, tzinfo, timezone
from pathlib import Path
import tempfile
import builtins
from unittest.mock import Mock, patch

from daily_forecast_features import (build_daily_revenue_features, DAILY_FEATURE_COLUMNS,
                                     load_daily_revenue_features)
from analytics_server import _forecast_serving_features
from train_forecast import (
    _frame_from_daily_rows,
    _prepare_forecast_frame,
    _validate_forecast_currency_contract,
    main,
)


def row(event_time, event_type='paid', amount_cents=1000, currency_code='USD', event_id='e'):
    return {'event_id': event_id, 'event_type': event_type, 'amount_cents': amount_cents,
            'currency_code': currency_code, 'event_time': event_time}


class DailyForecastFeatureTests(unittest.TestCase):
    def test_serving_vector_matches_training_features_for_next_synthetic_day(self):
        import pandas as pd
        from train_forecast import feature_rows

        values = [1000 + index * 17 for index in range(42)]
        dates = pd.date_range('2026-11-01', periods=len(values), freq='D')
        training_frame = pd.DataFrame({'event_date': dates, 'revenue_cents': values})
        target_date = dates[-1] + pd.Timedelta(days=1)
        training_with_target = pd.concat([
            training_frame,
            pd.DataFrame({'event_date': [target_date], 'revenue_cents': [0]}),
        ], ignore_index=True)
        expected = feature_rows(training_with_target).iloc[-1]
        history = values[-14:]

        serving = _forecast_serving_features(history, target_date.date(), len(values))

        self.assertEqual(serving['day_index'], int(expected['day_index']))
        self.assertEqual(serving['day_of_week'], int(expected['day_of_week']))
        self.assertEqual(serving['lag_7'], expected['lag_7'])
        self.assertEqual(serving['weekly_delta'], expected['weekly_delta'])

    def test_serving_feature_contract_rejects_invalid_history_and_index(self):
        from datetime import date

        history = list(range(14))
        cases = ((history[:-1], date(2026, 12, 20), 14),
                 ([*history[:-1], float('nan')], date(2026, 12, 20), 14),
                 (history, date(2026, 12, 20), True),
                 (history, date(2026, 12, 20), 13))
        for values, target, index in cases:
            with self.subTest(values=values[-1:] if values else values, index=index):
                with self.assertRaisesRegex(ValueError, 'invalid_prediction_request'):
                    _forecast_serving_features(values, target, index)

    def cutoff(self):
        return datetime(2026, 12, 21, 12, 0, 0, tzinfo=timezone.utc)

    def test_only_columns_returned(self):
        result = build_daily_revenue_features([], self.cutoff())
        self.assertEqual(result, [])
        self.assertEqual(set(DAILY_FEATURE_COLUMNS),
                         {'event_date', 'currency_code', 'revenue_cents', 'paid_bookings',
                          'cancelled_bookings', 'source_events', 'snapshot_as_of'})

    def test_events_after_cutoff_excluded_no_future_leakage(self):
        rows = [
            row(datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc), amount_cents=5000),
            row(datetime(2026, 12, 21, 11, 0, 0, tzinfo=timezone.utc), amount_cents=7000),
            row(datetime(2026, 12, 21, 13, 0, 0, tzinfo=timezone.utc), amount_cents=9000),
        ]
        result = build_daily_revenue_features(rows, self.cutoff())
        dates = {r['event_date'] for r in result}
        self.assertEqual(dates, {'2026-12-20', '2026-12-21'})
        self.assertEqual(len(result), 2)
        day21 = next(r for r in result if r['event_date'] == '2026-12-21')
        day20 = next(r for r in result if r['event_date'] == '2026-12-20')
        self.assertEqual(day21['revenue_cents'], 7000)  # 13:00 event excluded
        self.assertEqual(day20['revenue_cents'], 5000)
        self.assertEqual(day21['paid_bookings'], 1)

    def test_cutoff_date_without_time_accepted(self):
        rows = [row(datetime(2026, 12, 20, 23, 59, 59, tzinfo=timezone.utc), amount_cents=3000)]
        result = build_daily_revenue_features(rows, date(2026, 12, 21))
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]['revenue_cents'], 3000)

    def test_cancelled_events_counted_without_revenue(self):
        rows = [
            row(datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc), 'paid', 4000),
            row(datetime(2026, 12, 20, 11, 0, 0, tzinfo=timezone.utc), 'cancelled', 0),
            row(datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc), 'cancelled', 0),
        ]
        result = build_daily_revenue_features(rows, self.cutoff())
        self.assertEqual(result[0]['revenue_cents'], 4000)
        self.assertEqual(result[0]['paid_bookings'], 1)
        self.assertEqual(result[0]['cancelled_bookings'], 2)
        self.assertEqual(result[0]['source_events'], 3)

    def test_multiple_currencies_aggregated_separately(self):
        rows = [
            row(datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc), 'paid', 4000, 'USD'),
            row(datetime(2026, 12, 20, 11, 0, 0, tzinfo=timezone.utc), 'paid', 5000, 'EUR'),
        ]
        result = build_daily_revenue_features(rows, self.cutoff())
        self.assertEqual(len(result), 2)
        usd = next(r for r in result if r['currency_code'] == 'USD')
        eur = next(r for r in result if r['currency_code'] == 'EUR')
        self.assertEqual(usd['revenue_cents'], 4000)
        self.assertEqual(eur['revenue_cents'], 5000)

    def test_legacy_missing_currency_defaults_to_usd(self):
        result = build_daily_revenue_features([
            {'event_type': 'paid', 'amount_cents': 250, 'event_time':
             datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)},
        ], self.cutoff())
        self.assertEqual(result[0]['currency_code'], 'USD')

    def test_invalid_canonical_event_fields_fail_closed(self):
        event_time = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
        invalid_rows = [
            ({'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'XXX', 'event_time': event_time},
             'unsupported_currency_code'),
            ({'event_type': 'refunded', 'amount_cents': 100, 'currency_code': 'USD', 'event_time': event_time},
             'unsupported_event_type'),
            ({'event_type': 'paid', 'amount_cents': -1, 'currency_code': 'USD', 'event_time': event_time},
             'invalid_amount_cents'),
            ({'event_type': 'paid', 'amount_cents': 2**63, 'currency_code': 'USD',
              'event_time': event_time}, 'invalid_amount_cents'),
            ({'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD', 'event_time': None},
             'missing_event_time'),
        ]
        for event, reason in invalid_rows:
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                build_daily_revenue_features([event], self.cutoff())

    def test_daily_revenue_sum_overflow_fails_closed(self):
        events = [
            row(datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc),
                amount_cents=2**63 - 1, event_id='large-1'),
            row(datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc),
                amount_cents=1, event_id='large-2'),
        ]
        with self.assertRaisesRegex(ValueError, 'daily_revenue_overflow'):
            build_daily_revenue_features(events, self.cutoff())

    def test_naive_event_time_rejected(self):
        with self.assertRaises(ValueError):
            build_daily_revenue_features([row(datetime(2026, 12, 20, 10, 0, 0))], self.cutoff())

    def test_tzinfo_without_utc_offset_is_rejected_for_cutoff_and_events(self):
        class UnknownOffset(tzinfo):
            @staticmethod
            def utcoffset(_value):
                return None

        invalid_cutoff = datetime(2026, 12, 21, tzinfo=UnknownOffset())
        with self.assertRaisesRegex(ValueError, 'as_of_must_include_timezone'):
            build_daily_revenue_features([], invalid_cutoff)
        invalid_event = row(datetime(2026, 12, 20, 10, tzinfo=UnknownOffset()))
        with self.assertRaisesRegex(ValueError, 'event_time_must_include_timezone'):
            build_daily_revenue_features([invalid_event], self.cutoff())

    def test_non_datetime_cutoffs_fail_with_contract_error(self):
        for cutoff in ('2026-12-21T12:00:00Z', 0, object()):
            with self.subTest(cutoff=type(cutoff).__name__), self.assertRaisesRegex(
                    ValueError, 'as_of_must_include_timezone'):
                build_daily_revenue_features([], cutoff)

    def test_rows_sorted_by_date_then_currency(self):
        rows = [
            row(datetime(2026, 12, 21, 10, 0, 0, tzinfo=timezone.utc), 'paid', 1000, 'EUR'),
            row(datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc), 'paid', 1000, 'USD'),
        ]
        result = build_daily_revenue_features(rows, self.cutoff())
        self.assertEqual([(r['event_date'], r['currency_code']) for r in result],
                         [('2026-12-20', 'USD'), ('2026-12-21', 'EUR')])

    def test_database_loader_defaults_missing_cutoff_to_aware_utc_now(self):
        cursor = Mock()
        cursor.fetchall.return_value = []
        cursor.fetchone.return_value = {'latest_update': datetime(2026, 12, 21, 11, 59,
                                                                   tzinfo=timezone.utc)}
        connection = Mock()
        connection.__enter__ = Mock(return_value=connection)
        connection.__exit__ = Mock(return_value=False)
        connection.set_session = Mock()
        connection.cursor.return_value.__enter__ = Mock(return_value=cursor)
        connection.cursor.return_value.__exit__ = Mock(return_value=False)
        before = datetime.now(timezone.utc)
        with patch('psycopg2.connect', return_value=connection) as connect:
            self.assertEqual(load_daily_revenue_features('synthetic-db-url', None), [])
        after = datetime.now(timezone.utc)
        connect.assert_called_once_with('synthetic-db-url')
        connection.set_session.assert_called_once_with(
            isolation_level='REPEATABLE READ', readonly=True)
        query, params = cursor.execute.call_args.args
        self.assertIn('FROM canonical_booking_events', query)
        self.assertIn('WHERE NOT is_deleted AND event_time<=%s', query)
        cutoff = params[0]
        self.assertIsNotNone(cutoff.tzinfo)
        self.assertEqual(cutoff.utcoffset().total_seconds(), 0)
        self.assertGreaterEqual(cutoff, before)
        self.assertLessEqual(cutoff, after)

    def test_database_loader_rejects_historical_cutoff_before_latest_mutation(self):
        cursor = Mock()
        cursor.fetchone.return_value = {'latest_update': datetime(2026, 12, 21, 12, 1,
                                                                  tzinfo=timezone.utc)}
        connection = Mock()
        connection.__enter__ = Mock(return_value=connection)
        connection.__exit__ = Mock(return_value=False)
        connection.set_session = Mock()
        connection.cursor.return_value.__enter__ = Mock(return_value=cursor)
        connection.cursor.return_value.__exit__ = Mock(return_value=False)
        with patch('psycopg2.connect', return_value=connection):
            with self.assertRaisesRegex(ValueError, 'daily_forecast_historical_snapshot_unavailable'):
                load_daily_revenue_features('synthetic-db-url', self.cutoff())
        self.assertEqual(cursor.execute.call_count, 1)
        connection.set_session.assert_called_once_with(
            isolation_level='REPEATABLE READ', readonly=True)

    def test_database_loader_rejects_naive_mutation_boundary(self):
        cursor = Mock()
        cursor.fetchone.return_value = {'latest_update': datetime(2026, 12, 20, 12)}
        connection = Mock()
        connection.__enter__ = Mock(return_value=connection)
        connection.__exit__ = Mock(return_value=False)
        connection.set_session = Mock()
        connection.cursor.return_value.__enter__ = Mock(return_value=cursor)
        connection.cursor.return_value.__exit__ = Mock(return_value=False)
        with patch('psycopg2.connect', return_value=connection):
            with self.assertRaisesRegex(RuntimeError, 'daily_forecast_snapshot_boundary_unavailable'):
                load_daily_revenue_features('synthetic-db-url', self.cutoff())
        self.assertEqual(cursor.execute.call_count, 1)
        connection.set_session.assert_called_once_with(
            isolation_level='REPEATABLE READ', readonly=True)


class FrameFromDailyRowsTests(unittest.TestCase):
    def test_aggregates_same_currency_and_sorts(self):
        rows = [
            {'event_date': '2026-12-21', 'currency_code': 'USD', 'revenue_cents': 5000},
            {'event_date': '2026-12-20', 'currency_code': 'USD', 'revenue_cents': 4000},
            {'event_date': '2026-12-20', 'currency_code': 'USD', 'revenue_cents': 1000},
        ]
        frame = _frame_from_daily_rows(rows)
        self.assertEqual(list(frame.event_date.dt.date), [date(2026, 12, 20), date(2026, 12, 21)])
        self.assertEqual(list(frame.revenue_cents), [5000, 5000])
        self.assertEqual(list(frame.columns), ['event_date', 'revenue_cents'])

    def test_rejects_implicit_cross_currency_aggregation(self):
        rows = [
            {'event_date': '2026-12-20', 'currency_code': 'USD', 'revenue_cents': 4000},
            {'event_date': '2026-12-21', 'currency_code': 'EUR', 'revenue_cents': 5000},
        ]
        with self.assertRaisesRegex(ValueError, 'forecast_currency_selection_required'):
            _frame_from_daily_rows(rows)

    def test_rejects_malformed_daily_label_rows_instead_of_coercing_to_zero(self):
        valid = {'event_date': '2026-12-20', 'currency_code': 'USD',
                 'revenue_cents': 100}
        invalid_rows = (
            ({**valid, 'revenue_cents': None}, 'invalid_forecast_revenue_cents'),
            ({**valid, 'revenue_cents': ''}, 'invalid_forecast_revenue_cents'),
            ({**valid, 'revenue_cents': 1.5}, 'invalid_forecast_revenue_cents'),
            ({**valid, 'revenue_cents': True}, 'invalid_forecast_revenue_cents'),
            ({**valid, 'revenue_cents': -1}, 'invalid_forecast_revenue_cents'),
            ({**valid, 'event_date': '2026-2-20'}, 'invalid_forecast_event_date'),
            ({**valid, 'event_date': None}, 'invalid_forecast_event_date'),
            ({**valid, 'currency_code': 'XXX'}, 'invalid_forecast_currency'),
            ({'event_date': '2026-12-20', 'currency_code': 'USD'},
             'invalid_forecast_revenue_cents'),
        )
        for row, error in invalid_rows:
            with self.subTest(row=row), self.assertRaisesRegex(ValueError, error):
                _frame_from_daily_rows([row])

    def test_rejects_daily_aggregate_overflow_before_training(self):
        rows = [
            {'event_date': '2026-12-20', 'currency_code': 'USD',
             'revenue_cents': 2**63 - 1},
            {'event_date': '2026-12-20', 'currency_code': 'USD', 'revenue_cents': 1},
        ]
        with self.assertRaisesRegex(ValueError, 'forecast_daily_revenue_overflow'):
            _frame_from_daily_rows(rows)

    def test_rejects_mixed_currency_training_frame(self):
        import pandas as pd
        frame = pd.DataFrame({'event_date': ['2026-12-20', '2026-12-21'],
                              'currency_code': ['USD', 'EUR'],
                              'revenue_cents': [4000, 5000]})
        with self.assertRaisesRegex(ValueError, 'forecast_currency_selection_required'):
            _validate_forecast_currency_contract(frame)

    def test_booking_history_training_fails_before_external_runtime_access(self):
        with self.assertRaisesRegex(ValueError, 'booking_history_forecast_contract_unapproved'):
            main(use_booking_history=True, database_url='unused')

    def test_empty_returns_empty_frame(self):
        frame = _frame_from_daily_rows([])
        self.assertTrue(frame.empty)
        self.assertEqual(list(frame.columns), ['event_date', 'revenue_cents'])

    def test_forecast_training_frame_fails_closed_on_malformed_or_fractional_labels(self):
        import pandas as pd

        valid = pd.DataFrame({
            'event_date': pd.date_range('2026-01-01', periods=30, freq='D'),
            'revenue_cents': range(30),
        })
        prepared = _prepare_forecast_frame(valid)
        self.assertEqual(str(prepared.revenue_cents.dtype), 'int64')
        bad_frames = (
            (valid.assign(revenue_cents=[0] * 29 + [float('nan')]),
             'invalid_forecast_revenue_cents'),
            (valid.assign(revenue_cents=[0] * 29 + [float('inf')]),
             'invalid_forecast_revenue_cents'),
            (valid.assign(revenue_cents=[0] * 29 + [-1]),
             'invalid_forecast_revenue_cents'),
            (valid.assign(revenue_cents=[0] * 29 + [1.5]),
             'invalid_forecast_revenue_cents'),
            (valid.assign(event_date=[*valid.event_date[:-1], 'not-a-date']),
             'invalid_forecast_event_date'),
            (valid.assign(event_date=[*valid.event_date[:-1],
                                      pd.Timestamp('2026-01-30 12:00:00')]),
             'invalid_forecast_event_date'),
            (valid.assign(currency_code=['USD'] * 29 + [None]),
             'invalid_forecast_currency'),
            (valid.assign(currency_code=['USD'] * 29 + ['XXX']),
             'invalid_forecast_currency'),
        )
        for frame, error in bad_frames:
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                _prepare_forecast_frame(frame)

    def test_invalid_training_input_fails_before_mlflow_import_or_artifact_creation(self):
        import pandas as pd

        invalid = pd.DataFrame({
            'event_date': pd.date_range('2026-01-01', periods=30, freq='D'),
            'revenue_cents': [100.5] * 30,
        })
        original_import = builtins.__import__

        def reject_mlflow_import(name, *args, **kwargs):
            if name == 'mlflow' or name.startswith('mlflow.'):
                raise AssertionError('invalid input reached MLflow import')
            return original_import(name, *args, **kwargs)

        with tempfile.TemporaryDirectory() as directory:
            artifacts = Path(directory) / 'artifacts'
            with patch('builtins.__import__', side_effect=reject_mlflow_import), \
                    self.assertRaisesRegex(ValueError, 'invalid_forecast_revenue_cents'):
                main(input_frame=invalid, artifacts_dir=artifacts)
            self.assertFalse(artifacts.exists())


if __name__ == '__main__':
    unittest.main()
