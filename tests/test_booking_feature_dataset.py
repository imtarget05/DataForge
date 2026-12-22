from datetime import datetime, tzinfo, timezone
import unittest
from unittest.mock import MagicMock, patch

import booking_feature_dataset
from booking_feature_dataset import (build_feature_dataset_rows, load_feature_dataset,
                                     require_feature_history_coverage,
                                     visible_feature_versions_query)


class BookingFeatureDatasetTests(unittest.TestCase):
    def test_online_and_offline_version_queries_are_cutoff_bounded(self):
        cutoff = datetime(2026, 1, 3, tzinfo=timezone.utc)
        offline_sql, offline_params = visible_feature_versions_query(cutoff)
        online_sql, online_params = visible_feature_versions_query(cutoff, 'booking-1')
        self.assertIn('FROM canonical_booking_event_versions', offline_sql)
        self.assertIn('WHERE visible_at<=%s', offline_sql)
        self.assertEqual(offline_params, (cutoff,))
        self.assertIn('target_event_ids', online_sql)
        self.assertIn('JOIN target_event_ids t USING (event_id)', online_sql)
        self.assertIn('WHERE v.visible_at<=%s', online_sql)
        self.assertEqual(online_params, ('booking-1', cutoff))

    def test_cutoff_before_history_backfill_boundary_fails_closed(self):
        cursor = MagicMock()
        cursor.fetchone.return_value = {
            'completed_at': datetime(2026, 1, 5, tzinfo=timezone.utc)}
        with self.assertRaisesRegex(ValueError, 'feature_history_not_available_for_as_of'):
            require_feature_history_coverage(
                cursor, datetime(2026, 1, 4, tzinfo=timezone.utc))

    def test_offline_database_loader_selects_immutable_versions_at_cutoff(self):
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
        with patch('psycopg2.connect', return_value=connection):
            result = load_feature_dataset('synthetic-database-url', cutoff)
        self.assertEqual(result[0]['paid_amount_cents'], 500)
        query, params = cursor.execute.call_args.args
        self.assertIn('canonical_booking_event_versions', query)
        self.assertEqual(params, (cutoff,))

    def test_late_correction_does_not_change_snapshot_before_its_visibility(self):
        first_visible = {'event_id': 'event-1', 'booking_id': 'booking-1',
                         'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
                         'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc),
                         'is_deleted': False, 'visible_at': datetime(2026, 1, 2, tzinfo=timezone.utc),
                         'source_partition': 0, 'source_offset': 1}
        corrected = {**first_visible, 'amount_cents': 900,
                     'visible_at': datetime(2026, 1, 5, tzinfo=timezone.utc),
                     'source_offset': 2}
        rows = [first_visible, corrected]
        before = build_feature_dataset_rows(
            rows, datetime(2026, 1, 3, tzinfo=timezone.utc))[0]
        after = build_feature_dataset_rows(
            rows, datetime(2026, 1, 6, tzinfo=timezone.utc))[0]
        self.assertEqual(before['paid_amount_cents'], 500)
        self.assertEqual(after['paid_amount_cents'], 900)

    def test_shared_cutoff_selects_versions_once_for_all_bookings(self):
        cutoff = datetime(2026, 1, 3, tzinfo=timezone.utc)
        rows = [
            {'event_id': f'event-{booking}', 'booking_id': f'booking-{booking}',
             'event_type': 'paid', 'amount_cents': 100 + booking, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False,
             'visible_at': datetime(2026, 1, 2, tzinfo=timezone.utc),
             'source_partition': 0, 'source_offset': booking}
            for booking in range(1, 4)
        ]
        with patch.object(booking_feature_dataset, 'select_visible_event_versions',
                          wraps=booking_feature_dataset.select_visible_event_versions) as selector:
            result = build_feature_dataset_rows(rows, cutoff)
        self.assertEqual(len(result), 3)
        selector.assert_called_once_with(rows, cutoff)

    def test_late_tombstone_does_not_remove_event_before_its_visibility(self):
        first_visible = {'event_id': 'event-1', 'booking_id': 'booking-1',
                         'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
                         'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc),
                         'is_deleted': False, 'visible_at': datetime(2026, 1, 2, tzinfo=timezone.utc),
                         'source_partition': 0, 'source_offset': 1}
        tombstone = {**first_visible, 'is_deleted': True,
                     'visible_at': datetime(2026, 1, 5, tzinfo=timezone.utc),
                     'source_offset': 2}
        rows = [first_visible, tombstone]
        before = build_feature_dataset_rows(
            rows, datetime(2026, 1, 3, tzinfo=timezone.utc))
        after = build_feature_dataset_rows(
            rows, datetime(2026, 1, 6, tzinfo=timezone.utc))
        self.assertEqual(before[0]['paid_amount_cents'], 500)
        self.assertEqual(after, [])

    def test_version_order_tie_across_partitions_fails_closed(self):
        row = {'event_id': 'event-1', 'booking_id': 'booking-1',
               'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
               'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False,
               'topic': 'synthetic.a',
               'visible_at': datetime(2026, 1, 2, tzinfo=timezone.utc),
               'source_partition': 0, 'source_offset': 1}
        conflict = {**row, 'amount_cents': 900, 'source_partition': 1, 'source_offset': 1}
        with self.assertRaisesRegex(ValueError, 'booking_event_version_order_ambiguous'):
            build_feature_dataset_rows(
                [row, conflict], datetime(2026, 1, 3, tzinfo=timezone.utc))

    def test_version_order_tie_across_topics_fails_closed(self):
        row = {'event_id': 'event-1', 'booking_id': 'booking-1',
               'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
               'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False,
               'topic': 'synthetic.a', 'visible_at': datetime(2026, 1, 2, tzinfo=timezone.utc),
               'source_partition': 0, 'source_offset': 1}
        conflict = {**row, 'topic': 'synthetic.b', 'amount_cents': 900}
        with self.assertRaisesRegex(ValueError, 'booking_event_version_order_ambiguous'):
            build_feature_dataset_rows(
                [row, conflict], datetime(2026, 1, 3, tzinfo=timezone.utc))

    def test_unknown_utc_offset_is_rejected_before_database_access(self):
        class UnknownOffset(tzinfo):
            @staticmethod
            def utcoffset(_value):
                return None

        cutoff = datetime(2026, 1, 2, tzinfo=UnknownOffset())
        with self.assertRaisesRegex(ValueError, 'as_of_must_include_timezone'):
            build_feature_dataset_rows([], cutoff)
        with patch('psycopg2.connect') as connect, self.assertRaisesRegex(
                ValueError, 'as_of_must_include_timezone'):
            load_feature_dataset('synthetic-database-url', cutoff)
        connect.assert_not_called()

    def test_offline_snapshot_uses_online_point_in_time_contract(self):
        cutoff = datetime(2026, 1, 2, tzinfo=timezone.utc)
        rows = [
            {'booking_id': 'b-2', 'event_type': 'paid', 'amount_cents': 700, 'currency_code': 'EUR',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False},
            {'booking_id': 'b-1', 'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False},
            {'booking_id': 'b-1', 'event_type': 'paid', 'amount_cents': 300, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, 12, tzinfo=timezone.utc), 'is_deleted': True},
            {'booking_id': 'b-1', 'event_type': 'paid', 'amount_cents': 900, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 3, tzinfo=timezone.utc), 'is_deleted': False},
        ]
        result = build_feature_dataset_rows(rows, cutoff)
        self.assertEqual([row['booking_id'] for row in result], ['b-1', 'b-2'])
        self.assertEqual(result[0]['feature_version'], 'booking-history-v1')
        self.assertEqual(result[0]['paid_event_count'], 1)
        self.assertEqual(result[0]['paid_amount_cents'], 500)
        self.assertEqual(result[0]['currency_code'], 'USD')
        self.assertEqual(result[0]['event_age_days'], 1)

    def test_offline_training_rows_use_per_booking_decision_cutoffs(self):
        rows = [
            {'booking_id': 'early', 'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False},
            {'booking_id': 'late', 'event_type': 'paid', 'amount_cents': 200, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 2, tzinfo=timezone.utc), 'is_deleted': False},
        ]
        cutoffs = {'early': datetime(2026, 1, 3, tzinfo=timezone.utc),
                   'late': datetime(2026, 1, 5, tzinfo=timezone.utc)}
        result = build_feature_dataset_rows(rows, cutoffs)
        self.assertEqual([row['event_age_days'] for row in result], [2, 3])

    def test_offline_training_snapshot_aggregates_multiple_visible_events(self):
        cutoff = datetime(2026, 1, 5, tzinfo=timezone.utc)
        rows = [
            {'booking_id': 'history', 'event_type': 'paid', 'amount_cents': 400, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'is_deleted': False},
            {'booking_id': 'history', 'event_type': 'paid', 'amount_cents': 600, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 3, tzinfo=timezone.utc), 'is_deleted': False},
            {'booking_id': 'history', 'event_type': 'cancelled', 'amount_cents': 0, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 4, tzinfo=timezone.utc), 'is_deleted': False},
            {'booking_id': 'history', 'event_type': 'paid', 'amount_cents': 900, 'currency_code': 'USD',
             'event_time': datetime(2026, 1, 6, tzinfo=timezone.utc), 'is_deleted': False},
        ]
        result = build_feature_dataset_rows(rows, cutoff)[0]
        self.assertEqual(result['paid_event_count'], 2)
        self.assertEqual(result['cancelled_event_count'], 1)
        self.assertEqual(result['paid_amount_cents'], 1000)
        self.assertEqual(result['event_age_days'], 1)

    def test_offline_mixed_currency_snapshot_does_not_emit_false_scalar_total(self):
        cutoff = datetime(2026, 1, 5, tzinfo=timezone.utc)
        rows = [
            {'booking_id': 'mixed', 'event_type': 'paid', 'amount_cents': 400,
             'currency_code': 'USD', 'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc),
             'is_deleted': False},
            {'booking_id': 'mixed', 'event_type': 'paid', 'amount_cents': 600,
             'currency_code': 'EUR', 'event_time': datetime(2026, 1, 2, tzinfo=timezone.utc),
             'is_deleted': False},
        ]
        result = build_feature_dataset_rows(rows, cutoff)[0]
        self.assertTrue(result['multiple_currencies'])
        self.assertIsNone(result['paid_amount_cents'])
        self.assertIsNone(result['currency_code'])

    def test_offline_snapshot_requires_timezone_aware_cutoff(self):
        with self.assertRaisesRegex(ValueError, 'as_of_must_include_timezone'):
            build_feature_dataset_rows([], datetime(2026, 1, 2))

    def test_offline_snapshot_rejects_event_without_utc_offset(self):
        rows = [{
            'booking_id': 'booking-1', 'event_type': 'paid', 'amount_cents': 500,
            'currency_code': 'USD', 'event_time': datetime(2026, 1, 1),
            'is_deleted': False,
        }]
        cutoff = datetime(2026, 1, 2, tzinfo=timezone.utc)
        with self.assertRaisesRegex(ValueError, 'event_time_must_include_timezone'):
            build_feature_dataset_rows(rows, cutoff)

    def test_per_booking_cutoffs_fail_closed_for_missing_or_invalid_values(self):
        rows = [{'booking_id': 'booking-1', 'event_type': 'paid', 'amount_cents': 500,
                 'currency_code': 'USD', 'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc),
                 'is_deleted': False}]
        for cutoff in (None, '2026-01-02T00:00:00Z', datetime(2026, 1, 2)):
            with self.subTest(cutoff=cutoff), self.assertRaisesRegex(
                    ValueError, 'as_of_must_include_timezone'):
                build_feature_dataset_rows(rows, {'booking-1': cutoff})

    def test_offline_snapshot_rejects_invalid_cutoff_container(self):
        with self.assertRaisesRegex(ValueError, 'as_of_must_include_timezone'):
            build_feature_dataset_rows([], '2026-01-02T00:00:00Z')


if __name__ == '__main__':
    unittest.main()
