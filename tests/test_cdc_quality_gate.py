"""Pure checks for CDC source/sink reconciliation gate decisions."""
import unittest
from contextlib import redirect_stdout
import io
import json
from unittest.mock import MagicMock, patch

from scripts import e2e_cdc_quality_gate
from scripts.e2e_cdc_quality_gate import (
    count_ordered_source_sink_mismatches, count_source_sink_mismatches,
    minimum_quarantine_count, quality_gate_failures,
)


def healthy_args():
    return {
        'source_rows': 2, 'source_unique': 2,
        'sink_rows': 2, 'sink_unique': 2,
        'raw_rows': 3, 'raw_unique': 3,
        'quarantined_rows': 1, 'quarantine_unique': 1,
        'orphan_quarantine_rows': 0,
        'quarantine_reasons': {'invalid_amount_cents': 1},
        'minimum_quarantines': 1, 'mismatches': 0,
        'source_by_currency': {'USD': (1, 1), 'EUR': (1, 1)},
        'sink_by_currency': {'USD': (1, 1), 'EUR': (1, 1)},
    }


class CdcQualityGateTests(unittest.TestCase):
    def test_live_gate_uses_repeatable_read_read_only_snapshot_per_database(self):
        def connection_with(fetchone_values=(), fetchall_values=()):
            raw_connection = MagicMock()
            connection = raw_connection.__enter__.return_value
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.fetchone.side_effect = list(fetchone_values)
            cursor.fetchall.side_effect = list(fetchall_values)
            return raw_connection, connection

        warehouse, warehouse_session = connection_with(
            [(1, 0, 1), (2, 2), (1, 1), (0,)],
            [[('USD', 1, 1)], [('invalid_amount', 1)],
             [('event-1', 'booking-1', 'paid', 'USD', 100,
               '2026-12-20T10:00:00Z', False)]])
        source, source_session = connection_with(
            [(1, 1)],
            [[('event-1', 'booking-1', 'paid', 'USD', 100, '2026-12-20T10:00:00Z')],
             [('USD', 1, 1)]])
        connections = [warehouse, source]
        sessions = [warehouse_session, source_session]
        with patch.dict('os.environ', {
                'DATAFORGE_DATABASE_URL': 'synthetic-warehouse',
                'DATAFORGE_SOURCE_DATABASE_URL': 'synthetic-source'}), \
                patch.object(e2e_cdc_quality_gate.psycopg2, 'connect', side_effect=connections) as connect, \
                redirect_stdout(io.StringIO()) as output:
            result = e2e_cdc_quality_gate.main()
        self.assertEqual(result, 0)
        self.assertEqual(json.loads(output.getvalue())['result'], 'PASS')
        self.assertEqual(connect.call_count, 2)
        for connection in sessions:
            connection.set_session.assert_called_once_with(
                isolation_level='REPEATABLE READ', readonly=True)

    def test_matching_source_and_sink_currency_counts_pass(self):
        self.assertEqual(quality_gate_failures(**healthy_args()), [])

    def test_source_sink_mismatch_checker_detects_missing_deleted_or_changed_events(self):
        instant = '2026-12-20T10:00:00Z'
        source = [
            ('one', 'booking-one', 'paid', 'USD', 100, instant),
            ('two', 'booking-two', 'paid', 'EUR', 200, instant),
            ('three', 'booking-three', 'cancelled', 'USD', 300, instant),
        ]
        canonical = {
            'one': ('booking-one', 'paid', 'USD', 100, instant, False),
            'two': ('booking-two', 'paid', 'EUR', 200, instant, True),
            'three': ('booking-three', 'cancelled', 'USD', 301, instant, False),
        }
        self.assertEqual(count_source_sink_mismatches(source, canonical), 2)

    def test_source_sink_reconciliation_compares_timezone_aware_instants(self):
        source = [('event-1', 'booking-1', 'paid', 'USD', 100,
                   '2026-12-20T10:00:00+02:00')]
        canonical = {'event-1': ('booking-1', 'paid', 'USD', 100,
                                 '2026-12-20T08:00:00Z', False)}
        self.assertEqual(count_source_sink_mismatches(source, canonical), 0)

    def test_source_sink_reconciliation_counts_invalid_timestamps_as_mismatches(self):
        source = [
            ('event-naive', 'booking-1', 'paid', 'USD', 100, '2026-12-20T10:00:00'),
            ('event-invalid', 'booking-2', 'paid', 'USD', 100, 'not-a-time'),
        ]
        canonical = {
            'event-naive': ('booking-1', 'paid', 'USD', 100, '2026-12-20T10:00:00Z', False),
            'event-invalid': ('booking-2', 'paid', 'USD', 100, '2026-12-20T10:00:00Z', False),
        }
        self.assertEqual(count_source_sink_mismatches(source, canonical), 2)

    def test_source_sink_reconciliation_checks_all_event_fields(self):
        source = [('event-1', 'booking-1', 'paid', 'USD', 100, '2026-12-20T10:00:00Z')]
        cases = [
            ('booking-2', 'paid', 'USD', 100, '2026-12-20T10:00:00Z', False),
            ('booking-1', 'cancelled', 'USD', 100, '2026-12-20T10:00:00Z', False),
            ('booking-1', 'paid', 'USD', 100, '2026-12-20T10:00:01Z', False),
        ]
        for canonical_state in cases:
            with self.subTest(canonical_state=canonical_state):
                self.assertEqual(count_source_sink_mismatches(
                    source, {'event-1': canonical_state}), 1)

    def test_source_sink_reconciliation_rejects_unmatched_active_canonical_event(self):
        instant = '2026-12-20T10:00:00Z'
        source = [
            ('source-event', 'booking-1', 'paid', 'USD', 100, instant),
            ('missing-source-event', 'booking-2', 'paid', 'USD', 200, instant),
        ]
        canonical = {
            'source-event': ('booking-1', 'paid', 'USD', 100, instant, False),
            'unexpected-event': ('replacement-booking', 'paid', 'USD', 200, instant, False),
        }
        # Counts and currency totals match, but the identity sets do not.
        self.assertEqual(count_source_sink_mismatches(source, canonical), 2)

    def test_source_sink_reconciliation_allows_unmatched_deleted_tombstone(self):
        instant = '2026-12-20T10:00:00Z'
        source = [('source-event', 'booking-1', 'paid', 'USD', 100, instant)]
        canonical = {
            'source-event': ('booking-1', 'paid', 'USD', 100, instant, False),
            'deleted-event': ('booking-2', 'paid', 'USD', 200, instant, True),
        }
        self.assertEqual(count_source_sink_mismatches(source, canonical), 0)

    def test_ordered_reconciliation_streams_missing_events_and_deleted_tombstones(self):
        instant = '2026-12-20T10:00:00Z'
        source_events = iter((
            ('event-a', 'booking-a', 'paid', 'USD', 100, instant),
            ('event-e', 'booking-e', 'paid', 'USD', 500, instant),
        ))
        canonical_events = iter((
            ('event-a', 'booking-a', 'paid', 'USD', 100, instant, False),
            ('event-b', 'booking-b', 'paid', 'USD', 200, instant, True),
            ('event-c', 'booking-c', 'paid', 'USD', 300, instant, False),
        ))
        self.assertEqual(count_ordered_source_sink_mismatches(
            source_events, canonical_events), 2)

    def test_currency_mismatch_fails_even_when_other_counts_match(self):
        args = healthy_args()
        args['sink_by_currency'] = {'USD': (2, 2)}
        self.assertEqual(quality_gate_failures(**args), ['source_sink_currency_reconciliation'])

    def test_duplicate_coordinates_missing_quarantine_and_unreconciled_rows_fail(self):
        args = healthy_args()
        args.update(raw_rows=4, raw_unique=3, quarantined_rows=0, quarantine_unique=0,
                    quarantine_reasons={}, minimum_quarantines=1, mismatches=1)
        self.assertEqual(quality_gate_failures(**args), [
            'source_sink_reconciliation', 'raw_coordinate_uniqueness'])

    def test_quarantine_reason_total_must_match_quarantined_rows(self):
        args = healthy_args()
        args['quarantine_reasons'] = {'invalid_amount_cents': 2}
        self.assertEqual(quality_gate_failures(**args), ['quarantine_reason_counts'])

    def test_quarantine_coordinate_without_raw_record_fails(self):
        args = healthy_args()
        args['orphan_quarantine_rows'] = 1
        self.assertEqual(quality_gate_failures(**args), ['orphan_quarantine_coordinate'])

    def test_clean_window_with_no_quarantines_passes_positive_quarantine_floor(self):
        args = healthy_args()
        args.update(quarantined_rows=0, quarantine_unique=0,
                    quarantine_reasons={}, minimum_quarantines=1)
        self.assertEqual(quality_gate_failures(**args), [])

    def test_nonempty_quarantine_count_below_configured_floor_still_fails(self):
        args = healthy_args()
        args.update(quarantined_rows=1, quarantine_unique=1,
                    quarantine_reasons={'invalid_amount_cents': 1}, minimum_quarantines=2)
        self.assertEqual(quality_gate_failures(**args), ['minimum_quarantine_count'])

    def test_minimum_quarantine_count_must_be_positive(self):
        for configured in ('0', '-1', 'not-an-integer'):
            with self.subTest(configured=configured), self.assertRaisesRegex(
                    ValueError, 'minimum_quarantines_must_be_positive_integer'):
                minimum_quarantine_count(configured)
        args = healthy_args()
        args.update(minimum_quarantines=0, quarantined_rows=0,
                    quarantine_unique=0, quarantine_reasons={})
        self.assertEqual(quality_gate_failures(**args), ['invalid_minimum_quarantine_count'])

    def test_invalid_minimum_quarantine_configuration_fails_before_database_access(self):
        environment = {
            'DATAFORGE_DATABASE_URL': 'synthetic-warehouse-url',
            'DATAFORGE_SOURCE_DATABASE_URL': 'synthetic-source-url',
            'DATAFORGE_MIN_QUARANTINES': '0',
        }
        with patch.dict('os.environ', environment), \
                patch.object(e2e_cdc_quality_gate.psycopg2, 'connect') as connect, \
                self.assertRaisesRegex(SystemExit, 'minimum_quarantines_must_be_positive_integer'):
            e2e_cdc_quality_gate.main()
        connect.assert_not_called()


if __name__ == '__main__':
    unittest.main()
