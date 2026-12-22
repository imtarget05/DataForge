from datetime import datetime, tzinfo, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from analytics_server import (
    _booking_feature_vector,
    _aggregate_booking_feature_rows,
    _fraud_model_decision_time,
    _validate_fraud_history_currency,
)


class BookingFeatureContractTests(unittest.TestCase):
    def test_online_loader_uses_visible_version_before_late_correction(self):
        cutoff = datetime(2026, 1, 3, tzinfo=timezone.utc)
        versions = [
            {'event_id': 'event-1', 'booking_id': 'booking-1', 'event_type': 'paid',
             'amount_cents': 500, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False,
             'visible_at': datetime(2026, 1, 2, tzinfo=timezone.utc),
             'source_partition': 0, 'source_offset': 1},
            {'event_id': 'event-1', 'booking_id': 'booking-1', 'event_type': 'paid',
             'amount_cents': 900, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False,
             'visible_at': datetime(2026, 1, 5, tzinfo=timezone.utc),
             'source_partition': 0, 'source_offset': 2},
        ]
        connection = MagicMock()
        connection.__enter__.return_value = connection
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = {'completed_at': datetime(2026, 1, 1, tzinfo=timezone.utc)}
        cursor.fetchall.return_value = versions
        with tempfile.TemporaryDirectory() as directory, \
                patch('analytics_server.DATABASE_URL', 'synthetic-database-url'), \
                patch('analytics_server.psycopg2.connect', return_value=connection), \
                patch('analytics_server._monitoring_db', return_value=Path(directory) / 'monitor.sqlite'):
            snapshot = _booking_feature_vector('booking-1', cutoff)
        self.assertEqual(snapshot['features']['paid_amount_cents'], 500)
        query, params = cursor.execute.call_args.args
        self.assertIn('canonical_booking_event_versions', query)
        self.assertEqual(params, ('booking-1', cutoff))

    def test_online_loader_reports_missing_database_as_service_configuration_error(self):
        with patch('analytics_server.DATABASE_URL', ''), \
                patch('analytics_server.psycopg2.connect') as connect, \
                self.assertRaisesRegex(RuntimeError, 'feature_store_unavailable'):
            _booking_feature_vector('booking-1')
        connect.assert_not_called()

    def test_online_loader_rejects_tzinfo_without_offset_before_database_access(self):
        class UnknownOffset(tzinfo):
            @staticmethod
            def utcoffset(_value):
                return None

        with patch('analytics_server.DATABASE_URL', 'synthetic-database-url'), \
                patch('analytics_server.psycopg2.connect') as connect, \
                self.assertRaisesRegex(ValueError, 'as_of_must_include_timezone'):
            _booking_feature_vector(
                'booking-1', datetime(2026, 1, 2, tzinfo=UnknownOffset()))
        connect.assert_not_called()

    def test_fraud_model_cutoff_is_candidate_event_time_not_wall_clock(self):
        event_time = datetime(2026, 1, 2, 3, tzinfo=timezone.utc)
        self.assertEqual(_fraud_model_decision_time(event_time), event_time)
        with self.assertRaisesRegex(ValueError, 'event_time_must_include_timezone'):
            _fraud_model_decision_time(datetime(2026, 1, 2, 3))

    def test_model_scoring_fails_closed_on_mixed_currency_booking_history(self):
        cutoff = datetime(2026, 1, 3, tzinfo=timezone.utc)
        rows = [
            {'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False},
            {'event_type': 'paid', 'amount_cents': 400, 'currency_code': 'EUR',
             'event_time': datetime(2026, 1, 2, tzinfo=timezone.utc), 'is_deleted': False},
        ]
        snapshot = _aggregate_booking_feature_rows('booking-mixed', rows, cutoff)
        self.assertTrue(snapshot['features']['multiple_currencies'])
        self.assertIsNone(snapshot['features']['paid_amount_cents'])
        self.assertIsNone(snapshot['features']['currency_code'])
        with self.assertRaisesRegex(ValueError, 'mixed_currency_booking_history'):
            _validate_fraud_history_currency(snapshot)

    def test_model_scoring_accepts_single_currency_booking_history(self):
        cutoff = datetime(2026, 1, 3, tzinfo=timezone.utc)
        snapshot = _aggregate_booking_feature_rows('booking-usd', [{
            'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
            'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False,
        }], cutoff)
        self.assertIs(_validate_fraud_history_currency(snapshot), snapshot)

    def test_point_in_time_snapshot_excludes_future_events_and_tombstones(self):
        cutoff = datetime(2026, 1, 2, tzinfo=timezone.utc)
        rows = [
            {'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False},
            {'event_type': 'paid', 'amount_cents': 900, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 3, tzinfo=timezone.utc), 'is_deleted': False},
            {'event_type': 'cancelled', 'amount_cents': 0, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, 12, tzinfo=timezone.utc), 'is_deleted': True},
        ]
        result = _aggregate_booking_feature_rows('booking-1', rows, cutoff)
        self.assertEqual(result['features']['paid_event_count'], 1)
        self.assertEqual(result['features']['paid_amount_cents'], 500)
        self.assertEqual(result['snapshot_as_of'], cutoff.isoformat())

    def test_point_in_time_snapshot_rejects_event_without_utc_offset(self):
        cutoff = datetime(2026, 1, 2, tzinfo=timezone.utc)
        rows = [{
            'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
            'event_time': datetime(2026, 1, 1), 'is_deleted': False,
        }]
        with self.assertRaisesRegex(ValueError, 'event_time_must_include_timezone'):
            _aggregate_booking_feature_rows('booking-1', rows, cutoff)

    def test_feature_aggregation_matches_declared_contract(self):
        cutoff = datetime(2026, 1, 4, tzinfo=timezone.utc)
        rows = [
            {'event_type': 'paid', 'amount_cents': 1200, 'currency_code': 'EUR',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False},
            {'event_type': 'cancelled', 'amount_cents': 0, 'currency_code': 'EUR',
             'event_time': datetime(2026, 1, 2, tzinfo=timezone.utc), 'is_deleted': False},
        ]
        result = _aggregate_booking_feature_rows('booking-2', rows, cutoff)
        self.assertEqual(result['features']['paid_event_count'], 1)
        self.assertEqual(result['features']['cancelled_event_count'], 1)
        self.assertEqual(result['features']['paid_amount_cents'], 1200)
        self.assertEqual(result['features']['currency_code'], 'EUR')

    def test_feature_aggregation_rejects_invalid_visible_canonical_events(self):
        cutoff = datetime(2026, 1, 4, tzinfo=timezone.utc)
        valid = {'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
                 'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc),
                 'is_deleted': False}
        invalid_events = (
            {'event_type': 'refunded'}, {'currency_code': 'XXX'},
            {'amount_cents': None}, {'amount_cents': -1}, {'amount_cents': 1.5},
            {'is_deleted': 0},
        )
        for overrides in invalid_events:
            row = {**valid, **overrides}
            with self.subTest(overrides=overrides), self.assertRaisesRegex(
                    ValueError, 'invalid_booking_event'):
                _aggregate_booking_feature_rows('booking-1', [row], cutoff)

    def test_feature_aggregation_rejects_paid_amount_overflow(self):
        cutoff = datetime(2026, 1, 4, tzinfo=timezone.utc)
        rows = [
            {'event_type': 'paid', 'amount_cents': 2**63 - 1,
             'currency_code': 'USD', 'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc),
             'is_deleted': False},
            {'event_type': 'paid', 'amount_cents': 1, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 2, tzinfo=timezone.utc), 'is_deleted': False},
        ]
        with self.assertRaisesRegex(ValueError, 'invalid_booking_event'):
            _aggregate_booking_feature_rows('booking-1', rows, cutoff)


if __name__ == '__main__':
    unittest.main()
