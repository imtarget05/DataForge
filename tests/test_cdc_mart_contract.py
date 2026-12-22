"""In-process tests for the CDC loader-to-fact mart contract."""
from datetime import date
import os
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd
from sqlglot import parse_one

from data_exporters.export_cdc_revenue_mart import (
    MAX_GOLD_COUNT, MAX_GOLD_REVENUE_CENTS, _validate_gold_rows_limits,
    export_cdc_revenue_mart,
)
from data_loaders.load_canonical_cdc import load_canonical_cdc, test_output as test_cdc_loader_output
from scripts.e2e_cdc_mart import mart_snapshot
from transformers.deduplicate_cdc_booking_state import deduplicate_cdc_booking_state


def state(booking_id, event_date, status='paid', amount=100, currency='USD', count=1, deleted=False):
    return {
        'booking_id': booking_id,
        'event_date': event_date,
        'booking_status': status,
        'amount_cents': amount,
        'currency_code': currency,
        'source_events': count,
        'is_deleted': deleted,
    }


class CdcMartContractTests(unittest.TestCase):
    def test_mart_e2e_snapshot_fingerprints_ordered_fact_and_gold_contents(self):
        cursor = MagicMock()
        cursor.fetchone.side_effect = [(2, 'fact-digest'), (3, 'gold-digest')]
        snapshot = mart_snapshot(cursor)
        self.assertEqual(snapshot, {
            'facts': (2, 'fact-digest'),
            'gold': (3, 'gold-digest'),
        })
        fact_query, gold_query = (call.args[0] for call in cursor.execute.call_args_list)
        self.assertIn('ORDER BY snapshot_row.booking_id', fact_query)
        self.assertIn('ORDER BY snapshot_row.event_date,snapshot_row.currency_code', gold_query)
        self.assertIn('md5(COALESCE(string_agg(', fact_query)
        self.assertIn('md5(COALESCE(string_agg(', gold_query)
        self.assertIn('to_jsonb(snapshot_row)::text', fact_query)
        self.assertIn('to_jsonb(snapshot_row)::text', gold_query)
        self.assertIsNotNone(parse_one(fact_query, read='postgres'))
        self.assertIsNotNone(parse_one(gold_query, read='postgres'))

    def test_loader_passes_valid_replay_window_as_utc_date_parameters(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = []
        with patch.dict(os.environ, {
                'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused',
                'DATAFORGE_REPLAY_START_DATE': '2026-12-20',
                'DATAFORGE_REPLAY_END_DATE': '2026-12-21'}), \
                patch('psycopg2.connect', return_value=connection) as connect:
            frame = load_canonical_cdc()
        connect.assert_called_once_with('postgresql://synthetic-unused')
        self.assertTrue(frame.empty)
        query, parameters = cursor.execute.call_args.args
        self.assertIn("(event_time AT TIME ZONE 'UTC')::date BETWEEN %s::date AND %s::date", query)
        self.assertEqual(parameters, ('2026-12-20', '2026-12-20', '2026-12-21'))

    def test_loader_accepts_exactly_366_calendar_days(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = []
        with patch.dict(os.environ, {
                'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused',
                'DATAFORGE_REPLAY_START_DATE': '2024-01-01',
                'DATAFORGE_REPLAY_END_DATE': '2024-12-31'}), \
                patch('psycopg2.connect', return_value=connection) as connect:
            frame = load_canonical_cdc()
        connect.assert_called_once_with('postgresql://synthetic-unused')
        self.assertTrue(frame.empty)

    def test_loader_without_replay_window_selects_full_canonical_snapshot(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = []
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused'}, clear=False), \
                patch.dict(os.environ, {'DATAFORGE_REPLAY_START_DATE': '', 'DATAFORGE_REPLAY_END_DATE': ''}), \
                patch('psycopg2.connect', return_value=connection):
            load_canonical_cdc()
        parameters = cursor.execute.call_args.args[1]
        self.assertEqual(parameters, (None, None, None))

    def test_loader_quality_check_accepts_empty_snapshot_with_contract_columns(self):
        empty = pd.DataFrame(columns=[
            'booking_id', 'event_date', 'booking_status', 'amount_cents',
            'currency_code', 'source_events', 'is_deleted'])
        test_cdc_loader_output(empty)

    def test_loader_quality_check_rejects_missing_contract_column_on_empty_snapshot(self):
        empty = pd.DataFrame(columns=[
            'booking_id', 'event_date', 'booking_status', 'amount_cents',
            'currency_code', 'source_events'])
        with self.assertRaises(AssertionError):
            test_cdc_loader_output(empty)

    def test_replay_window_rejects_noncanonical_or_unbounded_dates_before_database(self):
        cases = (
            ({'DATAFORGE_REPLAY_START_DATE': 'not-a-date',
              'DATAFORGE_REPLAY_END_DATE': '2026-12-28'}, 'invalid_replay_date'),
            ({'DATAFORGE_REPLAY_START_DATE': '2026-W52-1',
              'DATAFORGE_REPLAY_END_DATE': '2026-12-28'}, 'replay_date_not_canonical'),
            ({'DATAFORGE_REPLAY_START_DATE': '2025-01-01',
              'DATAFORGE_REPLAY_END_DATE': '2026-12-31'}, 'replay_window_out_of_bounds'),
            ({'DATAFORGE_REPLAY_START_DATE': '2024-01-01',
              'DATAFORGE_REPLAY_END_DATE': '2025-01-01'}, 'replay_window_out_of_bounds'),
        )
        for overrides, error in cases:
            environment = {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused', **overrides}
            with self.subTest(error=error), \
                    patch.dict(os.environ, environment), \
                    patch('psycopg2.connect') as connect, \
                    self.assertRaisesRegex(ValueError, error):
                load_canonical_cdc()
            connect.assert_not_called()

    def test_gold_rows_enforce_revenue_and_count_column_limits(self):
        _validate_gold_rows_limits([
            ('2026-12-20', 'USD', MAX_GOLD_REVENUE_CENTS, MAX_GOLD_COUNT,
             MAX_GOLD_COUNT, MAX_GOLD_COUNT),
        ])
        invalid_rows = (
            ('2026-12-20', 'USD', MAX_GOLD_REVENUE_CENTS + 1, 0, 0, 0),
            ('2026-12-20', 'USD', 0, MAX_GOLD_COUNT + 1, 0, 0),
            ('2026-12-20', 'USD', 0, 0, MAX_GOLD_COUNT + 1, 0),
            ('2026-12-20', 'USD', 0, 0, 0, MAX_GOLD_COUNT + 1),
        )
        for row in invalid_rows:
            with self.subTest(row=row), self.assertRaisesRegex(
                    ValueError, 'cdc_gold_aggregate_overflow'):
                _validate_gold_rows_limits([row])

    def test_incremental_tombstone_deletes_fact_and_empty_currency_day_gold(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [('2026-12-20', 'USD')]
        cursor.fetchone.side_effect = [(0, 0, 0, 0), (0,), (0, 0, 0, 0, 0, 0, None, True)]
        tombstone = pd.DataFrame([
            state('deleted-last-booking', date(2026, 12, 20), deleted=True),
        ])
        with patch.dict(os.environ, {
                'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused',
                'DATAFORGE_REPLAY_START_DATE': '2026-12-20',
                'DATAFORGE_REPLAY_END_DATE': '2026-12-20'}), \
                patch('psycopg2.connect', return_value=connection), \
                patch('psycopg2.extras.execute_values') as execute_values:
            export_cdc_revenue_mart(tombstone)
        sql_statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertTrue(any('DELETE FROM cdc_fact_booking_state' in sql for sql in sql_statements))
        self.assertTrue(any('DELETE FROM cdc_gold_daily_revenue WHERE event_date=' in sql
                            for sql in sql_statements))
        execute_values.assert_not_called()

    def test_incremental_state_move_rebuilds_old_and_new_currency_date_grains(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [('2026-12-20', 'USD')]
        cursor.fetchone.side_effect = [(0, 0, 0, 0), (500, 1, 0, 1), (0,), (1, 1, 0, 0, 0, 0, None, False)]
        moved_state = pd.DataFrame([
            state('moved-booking', date(2026, 12, 21), amount=500,
                  currency='EUR', count=1),
        ])
        with patch.dict(os.environ, {
                'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused',
                'DATAFORGE_REPLAY_START_DATE': '2026-12-21',
                'DATAFORGE_REPLAY_END_DATE': '2026-12-21'}), \
                patch('psycopg2.connect', return_value=connection), \
                patch('psycopg2.extras.execute_values') as execute_values:
            export_cdc_revenue_mart(moved_state)

        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertTrue(any('SELECT DISTINCT date_key::text,currency_code' in sql
                            for sql in statements))
        self.assertTrue(any('DELETE FROM cdc_gold_daily_revenue WHERE event_date=%s::date '
                            'AND currency_code=%s' in sql for sql in statements))
        self.assertEqual(execute_values.call_count, 3)
        gold_rows = execute_values.call_args.args[2]
        self.assertEqual(gold_rows, [('2026-12-21', 'EUR', 500, 1, 0, 1)])

    def test_empty_full_snapshot_clears_stale_fact_and_gold_rows(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.side_effect = [[('2026-12-19', 'USD')], []]
        cursor.fetchone.side_effect = [(0,), (0, 0, 0, 0, 0, 0, None, True)]
        empty_snapshot = pd.DataFrame(columns=[
            'booking_id', 'event_date', 'booking_status', 'amount_cents',
            'currency_code', 'source_events', 'is_deleted'])
        normalized_empty_snapshot = deduplicate_cdc_booking_state(empty_snapshot)
        with patch.dict(os.environ, {
                'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused',
                'DATAFORGE_REPLAY_START_DATE': '',
                'DATAFORGE_REPLAY_END_DATE': ''}), \
                patch('psycopg2.connect', return_value=connection), \
                patch('psycopg2.extras.execute_values') as execute_values:
            export_cdc_revenue_mart(normalized_empty_snapshot)
        sql_statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertTrue(any('DELETE FROM cdc_fact_booking_state f WHERE NOT EXISTS' in sql
                            for sql in sql_statements))
        self.assertTrue(any('DELETE FROM cdc_gold_daily_revenue' in sql
                            for sql in sql_statements))
        execute_values.assert_not_called()

    def test_gold_aggregate_overflow_fails_before_database_connection(self):
        maximum_amount = 2**63 - 1
        maximum_events = 2**31 - 1
        cases = (
            pd.DataFrame([
                state('large-a', date(2026, 12, 20), amount=maximum_amount),
                state('large-b', date(2026, 12, 20), amount=maximum_amount),
            ]),
            pd.DataFrame([
                state('many-a', date(2026, 12, 20), count=maximum_events),
                state('many-b', date(2026, 12, 20), count=maximum_events),
            ]),
        )
        for frame in cases:
            with self.subTest(rows=frame.booking_id.tolist()), \
                    patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused'}), \
                    patch('psycopg2.connect') as connect, \
                    self.assertRaisesRegex(ValueError, 'cdc_gold_aggregate_overflow'):
                export_cdc_revenue_mart(frame)
            connect.assert_not_called()

    def test_empty_canonical_snapshot_is_valid_empty_fact_set(self):
        frame = pd.DataFrame(columns=[
            'booking_id', 'event_date', 'booking_status', 'amount_cents',
            'currency_code', 'source_events', 'is_deleted'])
        result = deduplicate_cdc_booking_state(frame)
        self.assertTrue(result.empty)
        self.assertEqual(list(result.columns), [
            'booking_id', 'event_date', 'booking_status', 'amount_cents',
            'currency_code', 'source_events', 'is_deleted'])

    def test_valid_current_states_keep_currency_and_tombstone_rows(self):
        frame = pd.DataFrame([
            state('booking-usd', date(2026, 12, 20), amount=2400, currency='USD', count=2),
            state('booking-eur', date(2026, 12, 19), status='cancelled', amount=0,
                  currency='EUR', count=3),
            state('deleted-booking', date(2026, 12, 21), currency=None, deleted=True),
        ])
        result = deduplicate_cdc_booking_state(frame)
        self.assertEqual(result.booking_id.tolist(), [
            'booking-eur', 'booking-usd', 'deleted-booking'])
        self.assertEqual(result.loc[result.booking_id == 'booking-usd', 'currency_code'].item(), 'USD')
        self.assertEqual(result.loc[result.booking_id == 'booking-eur', 'booking_status'].item(), 'cancelled')
        self.assertTrue(result.loc[result.booking_id == 'deleted-booking', 'is_deleted'].item())

    def test_duplicate_current_booking_states_fail_closed(self):
        frame = pd.DataFrame([
            state('duplicate', date(2026, 12, 19), amount=100),
            state('duplicate', date(2026, 12, 20), amount=200),
        ])
        with self.assertRaisesRegex(ValueError, 'duplicate_cdc_booking_state'):
            deduplicate_cdc_booking_state(frame)

    def test_invalid_fact_contract_values_fail_closed(self):
        cases = [
            (state('bad-currency', date(2026, 12, 20), currency='XXX'), 'invalid_cdc_currency_code'),
            (state('bad-date', '2026-02-30'), 'invalid_cdc_event_date'),
            (state('timestamp-date', pd.Timestamp('2026-12-20T00:00:00Z')), 'invalid_cdc_event_date'),
            (state('bad-status', date(2026, 12, 20), status='refunded'), 'invalid_cdc_booking_status'),
            (state(123, date(2026, 12, 20)), 'invalid_cdc_booking_id'),
            (state('negative', date(2026, 12, 20), amount=-1), 'invalid_cdc_amount_cents'),
            (state('boolean', date(2026, 12, 20), amount=True), 'invalid_cdc_amount_cents'),
            (state('amount-overflow', date(2026, 12, 20), amount=2**63), 'invalid_cdc_amount_cents'),
            (state('no-source', date(2026, 12, 20), count=0), 'invalid_cdc_source_events'),
            (state('source-overflow', date(2026, 12, 20), count=2**31), 'invalid_cdc_source_events'),
            (state('bad-delete-flag', date(2026, 12, 20), deleted=1), 'invalid_cdc_delete_flag'),
        ]
        for row, error in cases:
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                deduplicate_cdc_booking_state(pd.DataFrame([row]))


if __name__ == '__main__':
    unittest.main()
