import base64
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import jsonschema

from data_loaders import load_booking_events as booking_loader
from data_loaders.load_booking_events import load_booking_events, validate_events
from transformers.deduplicate_and_aggregate import deduplicate_and_aggregate
from scripts.cdc_consumer import (
    INVALID_JSON_MARKER, MAX_JSON_NESTING, _deserialize_json, _validate_entity,
    main as run_cdc_consumer, persist, persist_and_commit, ensure_quarantine_schema,
)


class QualityAndAggregationTests(unittest.TestCase):
    def test_cdc_startup_creates_and_idempotently_backfills_feature_history(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        ensure_quarantine_schema(connection)
        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertTrue(any('CREATE TABLE IF NOT EXISTS canonical_booking_event_versions' in sql
                            for sql in statements))
        backfill = next(sql for sql in statements
                        if "SELECT '__dataforge_canonical_backfill__'" in sql)
        self.assertIn("'__dataforge_canonical_backfill__'", backfill)
        self.assertIn('AND NOT EXISTS', backfill)
        self.assertIn('m.completed_at', backfill)
        lock_index = next(index for index, sql in enumerate(statements)
                          if 'LOCK TABLE booking_feature_history_migrations' in sql)
        insert_index = next(index for index, sql in enumerate(statements)
                            if "INSERT INTO booking_feature_history_migrations" in sql)
        boundary_index = next(index for index, sql in enumerate(statements)
                              if 'SET completed_at=clock_timestamp()' in sql)
        backfill_index = statements.index(backfill)
        self.assertLess(lock_index, insert_index)
        self.assertLess(insert_index, boundary_index)
        self.assertLess(boundary_index, backfill_index)
        self.assertFalse(any('UPDATE canonical_booking_event_versions' in sql
                             for sql in statements))

    def test_newly_applied_cdc_state_is_written_to_immutable_feature_history(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = None
        cursor.rowcount = 1
        entity = {'schema_version': 2, 'event_id': 'versioned-event',
                  'booking_id': 'booking-1', 'event_type': 'paid', 'amount_cents': 300,
                  'currency_code': 'USD', 'event_time': '2026-12-20T10:00:00Z'}
        record = SimpleNamespace(value={'op': 'u', 'after': entity},
                                 key={'event_id': entity['event_id']}, topic='synthetic.topic',
                                 partition=2, offset=12)

        persist(connection, record)

        history = next(call for call in cursor.execute.call_args_list
                       if 'INSERT INTO canonical_booking_event_versions' in call.args[0])
        self.assertEqual(history.args[1][:4], ('synthetic.topic', 2, 12, 'versioned-event'))
        self.assertFalse(history.args[1][-1])

    def test_stale_cdc_state_does_not_enter_immutable_feature_history(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [None, (2,)]
        record = SimpleNamespace(value={'op': 'd', 'before': {
            'schema_version': 2, 'event_id': 'stale-version', 'booking_id': 'booking-1',
            'event_type': 'paid', 'amount_cents': 300, 'currency_code': 'USD',
            'event_time': '2026-12-20T10:00:00Z'}}, key={'event_id': 'stale-version'},
            topic='synthetic.topic', partition=2, offset=11)

        def execute_side_effect(sql, *_args):
            cursor.rowcount = 1 if 'raw_cdc_events' in sql else 0

        with patch.object(cursor, 'execute', side_effect=execute_side_effect):
            persist(connection, record)

        self.assertFalse(any('INSERT INTO canonical_booking_event_versions' in call.args[0]
                             for call in cursor.execute.call_args_list))

    def test_consumer_restart_configuration_uses_group_offsets_without_auto_commit(self):
        consumer = MagicMock()
        consumer.poll.return_value = {}
        connection = MagicMock()
        with patch('sys.argv', ['cdc_consumer', '--idle-timeout', '0.5']), \
                patch('scripts.cdc_consumer.KafkaConsumer', return_value=consumer) as create_consumer, \
                patch('scripts.cdc_consumer.psycopg2.connect', return_value=connection), \
                patch('scripts.cdc_consumer.time.monotonic', side_effect=[0.0, 1.0]):
            run_cdc_consumer()
        self.assertEqual(create_consumer.call_args.args[0], 'dataforge.public.booking_events')
        self.assertEqual(create_consumer.call_args.kwargs['group_id'], 'dataforge-canonical-sink-v1')
        self.assertFalse(create_consumer.call_args.kwargs['enable_auto_commit'])
        self.assertEqual(create_consumer.call_args.kwargs['auto_offset_reset'], 'earliest')
        self.assertEqual(create_consumer.call_args.kwargs['max_poll_records'], 1)
        consumer.close.assert_called_once_with()
        connection.close.assert_called_once_with()

    def test_consumer_closes_kafka_client_when_sink_connection_fails(self):
        consumer = MagicMock()
        with patch('sys.argv', ['cdc_consumer']), \
                patch('scripts.cdc_consumer.KafkaConsumer', return_value=consumer), \
                patch('scripts.cdc_consumer.psycopg2.connect',
                      side_effect=RuntimeError('synthetic sink unavailable')):
            with self.assertRaisesRegex(RuntimeError, 'synthetic sink unavailable'):
                run_cdc_consumer()
        consumer.close.assert_called_once_with()

        consumer.reset_mock()
        connection = MagicMock()
        connection.cursor.return_value.__enter__.return_value.execute.side_effect = RuntimeError(
            'synthetic schema init failed')
        with patch('sys.argv', ['cdc_consumer']), \
                patch('scripts.cdc_consumer.KafkaConsumer', return_value=consumer), \
                patch('scripts.cdc_consumer.psycopg2.connect', return_value=connection):
            with self.assertRaisesRegex(RuntimeError, 'synthetic schema init failed'):
                run_cdc_consumer()
        consumer.close.assert_called_once_with()
        connection.close.assert_called_once_with()

    def test_database_connection_closes_even_if_kafka_close_raises(self):
        consumer = MagicMock()
        consumer.poll.side_effect = RuntimeError('synthetic poll failure')
        consumer.close.side_effect = RuntimeError('synthetic kafka close failure')
        connection = MagicMock()
        with patch('sys.argv', ['cdc_consumer']), \
                patch('scripts.cdc_consumer.KafkaConsumer', return_value=consumer), \
                patch('scripts.cdc_consumer.psycopg2.connect', return_value=connection):
            with self.assertRaisesRegex(RuntimeError, 'synthetic kafka close failure'):
                run_cdc_consumer()
        consumer.close.assert_called_once_with()
        connection.close.assert_called_once_with()

    def test_kafka_offset_commits_only_after_sink_persistence_succeeds(self):
        record = SimpleNamespace(topic='synthetic.topic', partition=2, offset=41, value={})
        events = []
        consumer = MagicMock()

        with patch('scripts.cdc_consumer.persist', side_effect=lambda *_: events.append('persist')):
            persist_and_commit(None, consumer, record)
        events.append('commit')
        self.assertEqual(events, ['persist', 'commit'])
        consumer.commit.assert_called_once()
        committed = consumer.commit.call_args.args[0]
        self.assertEqual(len(committed), 1)
        topic_partition, metadata = next(iter(committed.items()))
        self.assertEqual((topic_partition.topic, topic_partition.partition), ('synthetic.topic', 2))
        self.assertEqual(metadata.offset, 42)

        consumer.reset_mock()
        with patch('scripts.cdc_consumer.persist', side_effect=RuntimeError('synthetic database error')):
            with self.assertRaisesRegex(RuntimeError, 'synthetic database error'):
                persist_and_commit(None, consumer, record)
        consumer.commit.assert_not_called()

    def test_quarantined_record_is_durable_before_its_offset_is_committed(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [None, (3,)]
        record = SimpleNamespace(topic='synthetic.topic', partition=1, offset=8,
                                 key={'event_id': 'synthetic-invalid'}, value='not-an-envelope')
        consumer = MagicMock()
        persist_and_commit(connection, consumer, record)
        self.assertEqual(cursor.execute.call_count, 2)
        self.assertIn('raw_cdc_events', cursor.execute.call_args_list[0].args[0])
        self.assertIn('cdc_quarantine_events', cursor.execute.call_args_list[1].args[0])
        consumer.commit.assert_called_once()
        metadata = next(iter(consumer.commit.call_args.args[0].values()))
        self.assertEqual(metadata.offset, 9)

    def test_quarantine_insert_failure_rolls_back_and_leaves_offset_uncommitted(self):
        connection = MagicMock()
        connection.__exit__.return_value = False
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.execute.side_effect = [None, RuntimeError('synthetic quarantine write failure')]
        record = SimpleNamespace(topic='synthetic.topic', partition=1, offset=8,
                                 key={'event_id': 'synthetic-invalid'}, value='not-an-envelope')
        consumer = MagicMock()
        with self.assertRaisesRegex(RuntimeError, 'synthetic quarantine write failure'):
            persist_and_commit(connection, consumer, record)
        self.assertEqual(cursor.execute.call_count, 2)
        self.assertIn('raw_cdc_events', cursor.execute.call_args_list[0].args[0])
        self.assertIn('cdc_quarantine_events', cursor.execute.call_args_list[1].args[0])
        self.assertIs(connection.__exit__.call_args.args[0], RuntimeError)
        consumer.commit.assert_not_called()

    def test_crash_injection_hook_runs_after_database_commit_before_kafka_commit(self):
        connection = MagicMock()
        consumer = MagicMock()
        record = SimpleNamespace(topic='synthetic.topic', partition=0, offset=12,
                                 key={'event_id': 'synthetic-invalid'}, value='invalid')
        events = []
        connection.__exit__.side_effect = lambda *_args: events.append('database_commit')
        consumer.commit.side_effect = lambda *_args, **_kwargs: events.append('kafka_commit')
        persist_and_commit(connection, consumer, record,
                           after_persist=lambda: events.append('crash_hook'))
        self.assertEqual(events, ['database_commit', 'crash_hook', 'kafka_commit'])

        consumer.reset_mock()
        with patch('scripts.cdc_consumer.persist'):
            with self.assertRaisesRegex(RuntimeError, 'synthetic crash'):
                persist_and_commit(connection, consumer, record,
                                   after_persist=lambda: (_ for _ in ()).throw(
                                       RuntimeError('synthetic crash')))
        consumer.commit.assert_not_called()

    def test_identical_kafka_coordinate_replay_is_a_noop(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.execute.side_effect = [None, None]
        cursor.rowcount = 0
        cursor.fetchone.return_value = (True, True, True)
        record = SimpleNamespace(
            value={'op': 'c', 'after': {
                'schema_version': 2, 'event_id': 'conflicting-replay', 'booking_id': 'booking-1',
                'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD',
                'event_time': '2026-12-20T10:00:00Z',
            }},
            key={'event_id': 'conflicting-replay'}, topic='synthetic.topic', partition=0, offset=10,
        )
        consumer = MagicMock()
        persist_and_commit(connection, consumer, record)
        self.assertEqual(cursor.execute.call_count, 2)
        self.assertIn('raw_cdc_events', cursor.execute.call_args.args[0])
        self.assertIn('IS NOT DISTINCT FROM', cursor.execute.call_args.args[0])
        consumer.commit.assert_called_once()
        metadata = next(iter(consumer.commit.call_args.args[0].values()))
        self.assertEqual(metadata.offset, 11)

    def test_changed_payload_at_existing_kafka_coordinate_is_quarantined_without_copy(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 0
        cursor.fetchone.return_value = (True, False, True)
        events = []

        def execute(sql, *_args):
            if 'cdc_quarantine_events' in sql:
                events.append('quarantine')

        cursor.execute.side_effect = execute
        connection.__exit__.side_effect = lambda *_args: events.append('database_commit')
        record = SimpleNamespace(
            value={'op': 'u', 'after': {
                'schema_version': 2, 'event_id': 'conflicting-replay', 'booking_id': 'booking-1',
                'event_type': 'paid', 'amount_cents': 900, 'currency_code': 'USD',
                'event_time': '2026-12-20T10:00:00Z',
            }},
            key={'event_id': 'conflicting-replay'}, topic='synthetic.topic', partition=0, offset=10,
        )
        consumer = MagicMock()
        consumer.commit.side_effect = lambda *_args, **_kwargs: events.append('kafka_commit')
        persist_and_commit(connection, consumer, record)
        self.assertEqual(cursor.execute.call_count, 3)
        self.assertIn('raw_cdc_events', cursor.execute.call_args_list[0].args[0])
        self.assertIn('IS NOT DISTINCT FROM', cursor.execute.call_args_list[1].args[0])
        quarantine = cursor.execute.call_args_list[2]
        self.assertIn('cdc_quarantine_events', quarantine.args[0])
        self.assertIn("WHERE EXCLUDED.reason='source_position_payload_mismatch'", quarantine.args[0])
        self.assertEqual(quarantine.args[1][3], 'source_position_payload_mismatch')
        self.assertIsNone(quarantine.args[1][4])
        self.assertEqual(events, ['quarantine', 'database_commit', 'kafka_commit'])

    def test_identical_debezium_replay_at_existing_coordinate_is_noop_then_commits_offset(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 0
        cursor.fetchone.return_value = (True, True, True)
        events = []
        connection.__exit__.side_effect = lambda *_args: events.append('database_commit')
        source = {'connector': 'postgresql', 'schema': 'public', 'table': 'booking_events'}
        image = {'event_id': 'same-debezium-event', 'booking_id': 'same-booking',
                 'event_type': 'paid', 'amount_cents': 400, 'currency_code': 'EUR',
                 'event_time': '2026-12-20T10:00:00Z',
                 'updated_at': '2026-12-22T17:00:00Z'}
        payload = {'source': source, 'op': 'c', 'after': image}
        record = SimpleNamespace(value=payload, key={'event_id': image['event_id']},
                                 topic='synthetic.booking_events', partition=2, offset=31)
        consumer = MagicMock()
        consumer.commit.side_effect = lambda *_args, **_kwargs: events.append('kafka_commit')

        persist_and_commit(connection, consumer, record)

        self.assertEqual(cursor.execute.call_count, 2)
        raw = cursor.execute.call_args_list[0]
        self.assertEqual(raw.args[1][4].adapted, payload)
        self.assertIn('IS NOT DISTINCT FROM', cursor.execute.call_args_list[1].args[0])
        self.assertFalse(any('canonical_booking_events' in call.args[0]
                             for call in cursor.execute.call_args_list))
        consumer.commit.assert_called_once()
        committed = next(iter(consumer.commit.call_args.args[0].values()))
        self.assertEqual(committed.offset, record.offset + 1)
        self.assertEqual(events, ['database_commit', 'kafka_commit'])

    def test_stale_source_event_keeps_canonical_order_and_commits_processed_kafka_offset(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [None, (3,)]
        record = SimpleNamespace(
            value={'op': 'u', 'after': {
                'schema_version': 2, 'event_id': 'same-event', 'booking_id': 'booking-1',
                'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD',
                'event_time': '2026-12-20T10:00:00Z',
            }},
            key={'event_id': 'same-event'}, topic='synthetic.topic', partition=3, offset=20,
        )
        consumer = MagicMock()

        executed_sql = []
        def execute_side_effect(sql, *_args):
            cursor.rowcount = 1 if 'raw_cdc_events' in sql else 0
            executed_sql.append(sql)
        with patch.object(cursor, 'execute', side_effect=execute_side_effect) as execute:
            persist_and_commit(connection, consumer, record)

        upsert_sql = next(sql for sql in executed_sql if 'INSERT INTO canonical_booking_events' in sql)
        parameters = next(call.args[1] for call in execute.call_args_list
                          if 'INSERT INTO canonical_booking_events' in call.args[0])
        self.assertIn('source_partition = EXCLUDED.source_partition', upsert_sql)
        self.assertIn('source_offset < EXCLUDED.source_offset', upsert_sql)
        self.assertEqual(parameters[-2:], (3, 20))
        consumer.commit.assert_called_once()
        committed = next(iter(consumer.commit.call_args.args[0].values()))
        self.assertEqual(committed.offset, 21)

    def test_late_update_after_delete_cannot_resurrect_canonical_event(self):
        """A replayed older row image must not replace a newer CDC delete."""
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [None, None, (3,)]

        def record(operation, offset, amount):
            entity = {'schema_version': 2, 'event_id': 'delete-replay-event',
                      'booking_id': 'booking-1', 'event_type': 'paid',
                      'amount_cents': amount, 'currency_code': 'USD',
                      'event_time': '2026-12-20T10:00:00Z'}
            return SimpleNamespace(value={'op': operation,
                                          'before': entity if operation == 'd' else None,
                                          'after': entity if operation != 'd' else None},
                                   key={'event_id': entity['event_id']},
                                   topic='synthetic.topic', partition=3, offset=offset)

        executed_sql = []
        executed_params = []

        upsert_count = 0
        def execute_side_effect(sql, *args):
            nonlocal upsert_count
            if 'raw_cdc_events' in sql:
                cursor.rowcount = 1
            elif 'INSERT INTO canonical_booking_events' in sql:
                upsert_count += 1
                cursor.rowcount = 1 if upsert_count == 1 else 0
            else:
                cursor.rowcount = 0
            executed_sql.append(sql)
            executed_params.append(args[0] if args else None)

        with patch.object(cursor, 'execute', side_effect=execute_side_effect):
            persist(connection, record('d', 20, 100))
            persist(connection, record('u', 19, 999))

        upserts = [sql for sql in executed_sql if 'INSERT INTO canonical_booking_events' in sql]
        self.assertEqual(len(upserts), 2)
        self.assertIn('source_partition = EXCLUDED.source_partition', upserts[-1])
        self.assertIn('source_offset < EXCLUDED.source_offset', upserts[-1])
        # The delete is applied at offset 20; the older update at 19 is a DB no-op.
        upsert_params = [params for sql, params in zip(executed_sql, executed_params)
                         if 'INSERT INTO canonical_booking_events' in sql]
        delete_params, stale_params = upsert_params
        self.assertTrue(delete_params[6])
        self.assertFalse(stale_params[6])

    def test_event_moving_partitions_is_quarantined_instead_of_silently_dropped(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        cursor.fetchone.side_effect = [None, (2,)]
        events = []
        connection.__exit__.side_effect = lambda *_args: events.append('database_commit')
        entity = {'schema_version': 2, 'event_id': 'moved-event', 'booking_id': 'booking-1',
                  'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
                  'event_time': '2026-12-20T10:00:00Z'}
        record = SimpleNamespace(value={'op': 'u', 'after': entity},
                                 key={'event_id': 'moved-event'}, topic='synthetic.topic',
                                 partition=3, offset=1)

        def execute_side_effect(sql, *_args):
            if 'INSERT INTO canonical_booking_events' in sql:
                cursor.rowcount = 0
            elif 'INSERT INTO raw_cdc_events' in sql:
                cursor.rowcount = 1
            elif 'INSERT INTO cdc_quarantine_events' in sql:
                events.append('quarantine')

        cursor.execute.side_effect = execute_side_effect
        consumer = MagicMock()
        consumer.commit.side_effect = lambda *_args, **_kwargs: events.append('kafka_commit')
        persist_and_commit(connection, consumer, record)

        partition_check = next(call for call in cursor.execute.call_args_list
                               if 'SELECT source_partition FROM canonical_booking_events' in call.args[0])
        quarantine = next(call for call in cursor.execute.call_args_list
                          if 'INSERT INTO cdc_quarantine_events' in call.args[0])
        self.assertEqual(partition_check.args[1], ('moved-event',))
        self.assertEqual(quarantine.args[1][3], 'source_partition_order_ambiguous')
        self.assertIsNone(quarantine.args[1][4])
        self.assertEqual(events, ['quarantine', 'database_commit', 'kafka_commit'])

    def test_unresolved_noop_canonical_upsert_does_not_commit_kafka_offset(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        cursor.fetchone.side_effect = [None, None]
        entity = {'schema_version': 2, 'event_id': 'vanished-event', 'booking_id': 'booking-1',
                  'event_type': 'paid', 'amount_cents': 500, 'currency_code': 'USD',
                  'event_time': '2026-12-20T10:00:00Z'}
        record = SimpleNamespace(value={'op': 'u', 'after': entity},
                                 key={'event_id': 'vanished-event'}, topic='synthetic.topic',
                                 partition=3, offset=2)

        def execute_side_effect(sql, *_args):
            if 'INSERT INTO canonical_booking_events' in sql:
                cursor.rowcount = 0
            elif 'INSERT INTO raw_cdc_events' in sql:
                cursor.rowcount = 1

        cursor.execute.side_effect = execute_side_effect
        consumer = MagicMock()
        with self.assertRaisesRegex(RuntimeError, 'canonical_source_position_conflict_unresolved'):
            persist_and_commit(connection, consumer, record)
        consumer.commit.assert_not_called()

    def test_cdc_row_event_id_must_match_kafka_key_event_id(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        entity = {'schema_version': 2, 'event_id': 'value-event', 'booking_id': 'booking-1',
                  'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD',
                  'event_time': '2026-12-20T10:00:00Z'}
        record = SimpleNamespace(value={'op': 'c', 'after': entity},
                                 key={'event_id': 'key-event'}, topic='synthetic.topic',
                                 partition=0, offset=13)
        persist(connection, record)
        self.assertEqual(cursor.execute.call_count, 2)
        quarantine_args = cursor.execute.call_args.args
        self.assertIn('cdc_quarantine_events', quarantine_args[0])
        self.assertEqual(quarantine_args[1][3], 'event_id_key_mismatch')

    def test_delete_key_identity_is_checked_against_before_image(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        cursor.fetchone.return_value = None
        before = {'schema_version': 2, 'event_id': 'delete-event', 'booking_id': 'booking-1',
                  'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD',
                  'event_time': '2026-12-20T10:00:00Z'}
        record = SimpleNamespace(
            value={'op': 'd', 'before': before,
                   'after': {**before, 'event_id': 'irrelevant-after-image'}},
            key={'event_id': 'delete-event'}, topic='synthetic.topic', partition=0, offset=14,
        )
        persist(connection, record)
        self.assertEqual(cursor.execute.call_count, 4)
        self.assertIn('canonical_booking_events', cursor.execute.call_args_list[2].args[0])

    def test_keyed_tombstone_is_raw_only_and_unkeyed_tombstone_is_quarantined(self):
        valid_connection = MagicMock()
        valid_cursor = valid_connection.cursor.return_value.__enter__.return_value
        valid_record = SimpleNamespace(value=None, key={'event_id': 'synthetic-tombstone'},
                                       topic='synthetic.topic', partition=0, offset=11)
        persist(valid_connection, valid_record)
        self.assertEqual(valid_cursor.execute.call_count, 1)
        self.assertIn('raw_cdc_events', valid_cursor.execute.call_args.args[0])

        invalid_connection = MagicMock()
        invalid_cursor = invalid_connection.cursor.return_value.__enter__.return_value
        invalid_record = SimpleNamespace(value=None, key=None, topic='synthetic.topic',
                                         partition=0, offset=12)
        persist(invalid_connection, invalid_record)
        self.assertEqual(invalid_cursor.execute.call_count, 2)
        quarantine_args = invalid_cursor.execute.call_args.args
        self.assertIn('cdc_quarantine_events', quarantine_args[0])
        self.assertEqual(quarantine_args[1][3], 'missing_event_id')

    def test_invalid_utf8_or_json_is_preserved_and_quarantined(self):
        malformed = b'\xff{not-json'
        decoded = _deserialize_json(malformed)
        self.assertEqual(decoded[INVALID_JSON_MARKER], '/3tub3QtanNvbg==')
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        record = SimpleNamespace(value=decoded, key={'event_id': 'synthetic-invalid-json'},
                                 topic='synthetic.topic', partition=1, offset=9)
        persist(connection, record)
        raw_args = cursor.execute.call_args_list[0].args
        quarantine_args = cursor.execute.call_args_list[1].args
        self.assertEqual(raw_args[1][-1], 'invalid_json')
        self.assertEqual(quarantine_args[1][3], 'invalid_json_payload')
        self.assertEqual(quarantine_args[1][4].adapted, decoded)

    def test_deeply_nested_invalid_json_is_quarantinable(self):
        malformed = ('[' * 10000 + ']' * 10000).encode()
        decoded = _deserialize_json(malformed)
        self.assertEqual(decoded[INVALID_JSON_MARKER], base64.b64encode(malformed).decode())

    def test_json_nesting_limit_is_bounded_and_ignores_brackets_in_strings(self):
        within_limit = ('[' * MAX_JSON_NESTING + '0' + ']' * MAX_JSON_NESTING).encode()
        self.assertIsInstance(_deserialize_json(within_limit), list)
        too_deep = ('[' * (MAX_JSON_NESTING + 1) + '0' +
                    ']' * (MAX_JSON_NESTING + 1)).encode()
        decoded = _deserialize_json(too_deep)
        self.assertEqual(decoded[INVALID_JSON_MARKER], base64.b64encode(too_deep).decode())
        literal_delimiters = _deserialize_json(b'{"text":"[[{{}}]]"}')
        self.assertEqual(literal_delimiters, {'text': '[[{{}}]]'})

    def test_cdc_non_object_json_envelopes_are_quarantined(self):
        for malformed in ([{'op': 'c'}], 'not-an-envelope', 42, False):
            with self.subTest(shape=type(malformed).__name__):
                connection = MagicMock()
                cursor = connection.cursor.return_value.__enter__.return_value
                record = SimpleNamespace(value=malformed, key=None, topic='synthetic.topic',
                                         partition=0, offset=7)
                persist(connection, record)
                self.assertEqual(cursor.execute.call_count, 2)
                raw_args = cursor.execute.call_args_list[0].args
                quarantine_args = cursor.execute.call_args_list[1].args
                self.assertIn('raw_cdc_events', raw_args[0])
                self.assertEqual(raw_args[1][-1], 'invalid_envelope')
                self.assertIn('cdc_quarantine_events', quarantine_args[0])
                self.assertEqual(quarantine_args[1][3], 'invalid_payload_shape')

    def test_cdc_non_object_row_images_are_quarantined(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        record = SimpleNamespace(value={'op': 'c', 'after': ['not', 'a', 'row']},
                                 key={'event_id': 'synthetic-event'}, topic='synthetic.topic',
                                 partition=0, offset=8)
        persist(connection, record)
        quarantine_args = cursor.execute.call_args_list[1].args
        self.assertEqual(quarantine_args[1][3], 'invalid_entity_shape')

    def test_cdc_schema_v1_v2_compatibility_and_unknown_version_rejection(self):
        base = {'event_id': 'schema-test', 'booking_id': 'schema-booking', 'event_type': 'paid',
                'amount_cents': 100, 'event_time': '2026-12-20T10:00:00Z'}
        self.assertIsNone(_validate_entity({**base, 'schema_version': 1}))
        self.assertIsNone(_validate_entity({**base, 'schema_version': 2, 'currency_code': 'EUR'}))
        self.assertIsNone(_validate_entity(base))  # legacy v1 rows without an explicit version remain readable
        self.assertEqual(_validate_entity({**base, 'event_id': '   '}), 'missing_event_id')
        self.assertEqual(_validate_entity({**base, 'booking_id': '\t '}), 'missing_booking_id')
        self.assertEqual(_validate_entity({**base, 'currency_code': 'USD'}), 'schema_version_required_for_v2')
        self.assertEqual(_validate_entity({**base, 'schema_version': 3, 'currency_code': 'USD'}), 'unsupported_schema_version')
        self.assertEqual(_validate_entity({**base, 'schema_version': 1, 'currency_code': 'USD'}), 'schema_version_field_mismatch')

    def test_debezium_postgres_images_keep_raw_envelope_and_normalize_canonical_rows(self):
        source = {'connector': 'postgresql', 'schema': 'public', 'table': 'booking_events'}
        for operation, image_name in (('c', 'after'), ('u', 'after'), ('d', 'before')):
            with self.subTest(operation=operation):
                connection = MagicMock()
                cursor = connection.cursor.return_value.__enter__.return_value
                cursor.rowcount = 1
                cursor.fetchone.return_value = None
                image = {'event_id': f'debezium-{operation}',
                         'booking_id': f'booking-{operation}', 'event_type': 'paid',
                         'amount_cents': 250, 'currency_code': 'EUR',
                         'event_time': '2026-12-20T10:00:00Z',
                         'updated_at': '2026-12-22T17:00:00Z'}
                payload = {'source': source, 'op': operation,
                           'after': image if operation in ('c', 'u') else None,
                           'before': image if operation == 'd' else None}
                record = SimpleNamespace(value=payload,
                                         key={'event_id': image['event_id']},
                                         topic='synthetic.booking_events',
                                         partition=0, offset=10)

                persist(connection, record)

                raw_payload = cursor.execute.call_args_list[0].args[1][4].adapted
                self.assertEqual(raw_payload, payload)
                self.assertIn(image_name, raw_payload)
                self.assertIn('updated_at', raw_payload[image_name])
                canonical = cursor.execute.call_args_list[2].args[1]
                self.assertEqual(canonical[4], 'EUR')
                self.assertEqual(canonical[6], operation == 'd')
                self.assertEqual(canonical[8], record.offset)

    def test_cdc_v1_update_compares_and_persists_its_default_usd_currency(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        cursor.fetchone.return_value = None
        entity = {'schema_version': 1, 'event_id': 'legacy-v1-update',
                  'booking_id': 'existing-usd-booking', 'event_type': 'paid',
                  'amount_cents': 150, 'event_time': '2026-12-20T10:00:00Z'}
        record = SimpleNamespace(value={'op': 'u', 'after': entity},
                                 key={'event_id': entity['event_id']},
                                 topic='synthetic.topic', partition=0, offset=50)

        persist(connection, record)

        self.assertEqual(cursor.execute.call_count, 4)
        mixed_currency_check = cursor.execute.call_args_list[1]
        self.assertIn('currency_code IS DISTINCT FROM %s', mixed_currency_check.args[0])
        self.assertEqual(mixed_currency_check.args[1], ('existing-usd-booking', 'USD'))
        upsert = cursor.execute.call_args_list[2]
        self.assertIn('INSERT INTO canonical_booking_events', upsert.args[0])
        self.assertEqual(upsert.args[1][4], 'USD')

    def test_cdc_v1_update_is_still_quarantined_against_existing_eur_booking(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = (1,)
        entity = {'schema_version': 1, 'event_id': 'legacy-v1-mixed',
                  'booking_id': 'existing-eur-booking', 'event_type': 'paid',
                  'amount_cents': 150, 'event_time': '2026-12-20T10:00:00Z'}
        record = SimpleNamespace(value={'op': 'u', 'after': entity},
                                 key={'event_id': entity['event_id']},
                                 topic='synthetic.topic', partition=0, offset=51)

        persist(connection, record)

        self.assertEqual(cursor.execute.call_count, 3)
        mixed_currency_check = cursor.execute.call_args_list[1]
        self.assertEqual(mixed_currency_check.args[1], ('existing-eur-booking', 'USD'))
        quarantine = cursor.execute.call_args_list[2]
        self.assertIn('cdc_quarantine_events', quarantine.args[0])
        self.assertEqual(quarantine.args[1][3], 'mixed_currency_for_booking')

    def test_cdc_json_schemas_match_legacy_v1_and_versioned_v2_validator_rules(self):
        from pathlib import Path
        root = Path(__file__).resolve().parents[1] / 'schemas'
        v1_schema = json.loads((root / 'booking-event-v1.schema.json').read_text())
        v2_schema = json.loads((root / 'booking-event-v2.schema.json').read_text())
        v1 = {'event_id': 'schema-v1', 'booking_id': 'booking-v1', 'event_type': 'paid',
              'amount_cents': 100, 'event_time': '2026-12-20T10:00:00Z'}
        v2 = {**v1, 'schema_version': 2, 'currency_code': 'USD'}
        jsonschema.validate(v1, v1_schema)
        jsonschema.validate(v2, v2_schema)
        for schema, valid in ((v1_schema, v1), (v2_schema, v2)):
            with self.subTest(schema=schema['title'], field='event_id'):
                with self.assertRaises(jsonschema.ValidationError):
                    jsonschema.validate({**valid, 'event_id': '   '}, schema)
            with self.subTest(schema=schema['title'], field='booking_id'):
                with self.assertRaises(jsonschema.ValidationError):
                    jsonschema.validate({**valid, 'booking_id': '\t '}, schema)
        maximum = 2**63 - 1
        jsonschema.validate({**v1, 'amount_cents': maximum}, v1_schema)
        with self.assertRaises(jsonschema.ValidationError):
            jsonschema.validate({**v2, 'amount_cents': maximum + 1}, v2_schema)
        with self.assertRaises(jsonschema.ValidationError):
            jsonschema.validate({**v1, 'currency_code': 'USD'}, v2_schema)

    def test_cdc_schema_rejects_properties_outside_v1_and_v2_contracts(self):
        base = {'event_id': 'schema-extra', 'booking_id': 'schema-booking', 'event_type': 'paid',
                'amount_cents': 100, 'event_time': '2026-12-20T10:00:00Z'}
        self.assertEqual(_validate_entity({**base, 'unexpected': 'value'}), 'additional_properties_not_allowed')
        self.assertEqual(_validate_entity({**base, 'schema_version': 2, 'currency_code': 'USD',
                                           'unexpected': 'value'}), 'additional_properties_not_allowed')

    def test_invalid_rows_are_quarantined_with_reasons(self):
        frame = pd.DataFrame([
            {'event_id': '', 'booking_id': 'b1', 'event_type': 'booking.paid.v1', 'amount_cents': -1, 'currency_code': 'USD', 'event_time': pd.NaT},
            {'event_id': 'e2', 'booking_id': 'b2', 'event_type': 'unknown', 'amount_cents': 'NaN', 'currency_code': 'XXX', 'event_time': pd.Timestamp('2026-01-01', tz='UTC')},
        ])
        valid, rejected = validate_events(frame)
        self.assertTrue(valid.empty)
        self.assertEqual(len(rejected), 2)
        self.assertIn('missing_event_id', rejected.iloc[0].reject_reasons)
        self.assertIn('negative_amount', rejected.iloc[0].reject_reasons)
        self.assertIn('unsupported_event_type', rejected.iloc[1].reject_reasons)
        self.assertIn('invalid_amount', rejected.iloc[1].reject_reasons)
        self.assertIn('invalid_currency_code', rejected.iloc[1].reject_reasons)

    def test_batch_validator_matches_json_schema_numeric_and_datetime_types(self):
        frame = pd.DataFrame([
            {'event_id': 'bool-amount', 'booking_id': 'b-bool', 'event_type': 'booking.paid.v1',
             'amount_cents': True, 'currency_code': 'USD', 'event_time': '2026-12-20T10:00:00Z'},
            {'event_id': 'bad-time', 'booking_id': 'b-bad', 'event_type': 'booking.paid.v1',
             'amount_cents': 100, 'currency_code': 'USD', 'event_time': 'not-a-time'},
            {'event_id': 'naive-time', 'booking_id': 'b-naive', 'event_type': 'booking.paid.v1',
             'amount_cents': 100, 'currency_code': 'USD', 'event_time': '2026-12-20T10:00:00'},
            {'event_id': 'valid', 'booking_id': 'b-valid', 'event_type': 'booking.paid.v1',
             'amount_cents': 100, 'currency_code': 'USD', 'event_time': '2026-12-20T10:00:00Z'},
        ])
        valid, rejected = validate_events(frame)
        self.assertEqual(valid.event_id.tolist(), ['valid'])
        self.assertEqual(dict(zip(rejected.event_id, rejected.reject_reasons)), {
            'bool-amount': 'invalid_amount',
            'bad-time': 'invalid_event_time',
            'naive-time': 'invalid_event_time',
        })

    def test_batch_and_cdc_amounts_must_fit_postgres_bigint(self):
        maximum = 2**63 - 1
        frame = pd.DataFrame([
            {'event_id': 'max-amount', 'booking_id': 'b-max', 'event_type': 'booking.paid.v1',
             'amount_cents': maximum, 'currency_code': 'USD', 'event_time': '2026-12-20T10:00:00Z'},
            {'event_id': 'overflow-amount', 'booking_id': 'b-overflow', 'event_type': 'booking.paid.v1',
             'amount_cents': maximum + 1, 'currency_code': 'USD', 'event_time': '2026-12-20T10:00:00Z'},
        ], dtype=object)
        valid, rejected = validate_events(frame)
        self.assertEqual(valid.event_id.tolist(), ['max-amount'])
        self.assertEqual(valid.amount_cents.tolist(), [maximum])
        self.assertEqual(dict(zip(rejected.event_id, rejected.reject_reasons)),
                         {'overflow-amount': 'amount_out_of_range'})

        base = {'schema_version': 2, 'event_id': 'range-event', 'booking_id': 'range-booking',
                'event_type': 'paid', 'currency_code': 'USD',
                'event_time': '2026-12-20T10:00:00Z'}
        self.assertIsNone(_validate_entity({**base, 'amount_cents': maximum}))
        self.assertEqual(_validate_entity({**base, 'amount_cents': maximum + 1}),
                         'amount_out_of_range')
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        record = SimpleNamespace(
            value={'op': 'c', 'after': {**base, 'amount_cents': maximum + 1}},
            key={'event_id': 'range-event'}, topic='synthetic.topic', partition=0, offset=15,
        )
        persist(connection, record)
        self.assertEqual(cursor.execute.call_count, 2)
        self.assertIn('cdc_quarantine_events', cursor.execute.call_args.args[0])
        self.assertEqual(cursor.execute.call_args.args[1][3], 'amount_out_of_range')

    def test_batch_validator_rejects_non_string_event_and_booking_ids(self):
        frame = pd.DataFrame([
            {'event_id': 123, 'booking_id': 'booking-a', 'event_type': 'booking.paid.v1',
             'amount_cents': 100, 'currency_code': 'USD', 'event_time': '2026-12-20T10:00:00Z'},
            {'event_id': 'event-b', 'booking_id': 456, 'event_type': 'booking.paid.v1',
             'amount_cents': 100, 'currency_code': 'USD', 'event_time': '2026-12-20T10:00:00Z'},
        ], dtype=object)
        valid, rejected = validate_events(frame)
        self.assertTrue(valid.empty)
        self.assertEqual(dict(zip(rejected.event_id, rejected.reject_reasons)), {
            123: 'invalid_event_id', 'event-b': 'invalid_booking_id',
        })

    def test_batch_validator_quarantines_unhashable_contract_values(self):
        frame = pd.DataFrame([{
            'event_id': ['event'], 'booking_id': {'booking': 'id'},
            'event_type': ['booking.paid.v1'], 'amount_cents': ['100'],
            'currency_code': ['USD'], 'event_time': ['2026-12-20T10:00:00Z'],
        }], dtype=object)
        valid, rejected = validate_events(frame)
        self.assertTrue(valid.empty)
        self.assertEqual(rejected.iloc[0].reject_reasons,
                         'invalid_event_id;invalid_booking_id;unsupported_event_type;'
                         'invalid_currency_code;invalid_amount;invalid_event_time')

    def test_csv_loader_preserves_digit_only_ids_as_text(self):
        content = ('event_id,booking_id,event_type,amount_cents,currency_code,event_time\n'
                   '123,456,booking.paid.v1,100,USD,2026-12-20T10:00:00Z\n')
        with tempfile.TemporaryDirectory() as temporary:
            fixture = Path(temporary) / 'events.csv'
            fixture.write_text(content)
            with patch.object(booking_loader, 'FIXTURE', str(fixture)), \
                    patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': ''}):
                loaded = load_booking_events()
        self.assertEqual(loaded[['event_id', 'booking_id']].iloc[0].tolist(), ['123', '456'])

    def test_batch_loader_accepts_explicit_local_csv_and_keeps_event_contract(self):
        content = ('event_id,booking_id,event_type,amount_cents,currency_code,event_time\n'
                   '00123,00456,booking.paid.v1,100,USD,2026-12-20T10:00:00Z\n'
                   'bad-amount,bad-booking,booking.paid.v1,not-an-amount,USD,2026-12-20T11:00:00Z\n')
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / 'synthetic-orders.csv'
            source.write_text(content)
            with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': '',
                                         'DATAFORGE_BATCH_INPUT_PATH': str(source)}):
                loaded = load_booking_events()
        self.assertEqual(loaded[['event_id', 'booking_id']].values.tolist(), [['00123', '00456']])
        self.assertEqual(loaded.iloc[0].amount_cents, 100)

    def test_explicit_batch_path_overrides_environment_and_missing_file_fails_closed(self):
        content = ('event_id,booking_id,event_type,amount_cents,currency_code,event_time\n'
                   'explicit,booking-explicit,booking.paid.v1,100,USD,2026-12-20T10:00:00Z\n')
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / 'explicit.csv'
            source.write_text(content)
            with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': '',
                                         'DATAFORGE_BATCH_INPUT_PATH': str(Path(temporary) / 'missing.csv')}):
                loaded = load_booking_events(input_path=source)
                with self.assertRaisesRegex(ValueError, 'batch_input_file_not_found'):
                    load_booking_events(input_path=Path(temporary) / 'missing.csv')
        self.assertEqual(loaded.event_id.tolist(), ['explicit'])

    def test_custom_batch_persists_valid_rows_and_quality_rejects_to_mock_ledger(self):
        content = ('event_id,booking_id,event_type,amount_cents,currency_code,event_time\n'
                   'valid,booking-valid,booking.paid.v1,100,USD,2026-12-20T10:00:00Z\n'
                   'invalid,booking-invalid,booking.paid.v1,not-an-amount,USD,2026-12-20T11:00:00Z\n')
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [('valid', 'booking-valid', 'booking.paid.v1', 100,
                                         'USD', pd.Timestamp('2026-12-20T10:00:00Z'))]
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / 'synthetic.csv'
            source.write_text(content)
            with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused'}), \
                    patch('psycopg2.connect', return_value=connection) as connect, \
                    patch('psycopg2.extras.execute_values') as execute_values:
                loaded = load_booking_events(input_path=source)
        connect.assert_called_once_with('postgresql://synthetic-unused')
        self.assertEqual(loaded.event_id.tolist(), ['valid'])
        self.assertTrue(any('INSERT INTO booking_event_rejects' in call.args[0]
                            for call in cursor.execute.call_args_list))
        self.assertEqual(execute_values.call_args.args[2][0][0], 'valid')

    def test_cancelled_booking_is_not_counted_as_paid_revenue(self):
        events = pd.DataFrame([
            {'event_id': 'p1', 'booking_id': 'b1', 'event_type': 'booking.paid.v1', 'amount_cents': 500, 'currency_code': 'USD', 'event_time': pd.Timestamp('2026-12-19T10:00:00Z')},
            {'event_id': 'c1', 'booking_id': 'b1', 'event_type': 'booking.cancelled.v1', 'amount_cents': 500, 'currency_code': 'USD', 'event_time': pd.Timestamp('2026-12-19T11:00:00Z')},
        ])
        mart = deduplicate_and_aggregate(events)
        self.assertEqual(int(mart.loc[mart.booking_status == 'paid', 'amount_cents'].sum()), 0)
        self.assertEqual(int((mart.booking_status == 'paid').sum()), 0)
        self.assertEqual(int((mart.booking_status == 'cancelled').sum()), 1)
        self.assertEqual(int(mart.source_events.sum()), 2)
        self.assertEqual(set(mart.currency_code), {'USD'})

    def test_fixture_reconciles_after_duplicate_event(self):
        fixture = pd.read_csv('fixtures/booking_events.csv', parse_dates=['event_time'])
        valid, rejected = validate_events(fixture)
        mart = deduplicate_and_aggregate(valid)
        self.assertEqual(len(rejected), 3)
        self.assertIn('invalid_currency_code', set(rejected.reject_reasons))
        self.assertIn('missing_event_id', set(rejected.reject_reasons))
        self.assertIn('invalid_amount', set(rejected.reject_reasons))
        paid_by_currency = mart.loc[mart.booking_status == 'paid'].groupby('currency_code').amount_cents.sum().to_dict()
        self.assertEqual(paid_by_currency, {'EUR': 490_000, 'USD': 1_090_000})
        self.assertEqual(mart.groupby(['currency_code', 'booking_status']).size().to_dict(),
                         {('EUR', 'paid'): 1, ('USD', 'cancelled'): 1, ('USD', 'paid'): 3})
        self.assertEqual(int(mart.source_events.sum()), 5)
        self.assertEqual(set(mart.currency_code), {'USD', 'EUR'})

    def test_daily_aggregation_input_keeps_currencies_separate(self):
        events = pd.DataFrame([
            {'event_id': 'usd-1', 'booking_id': 'usd-booking', 'event_type': 'booking.paid.v1', 'amount_cents': 1000, 'currency_code': 'USD', 'event_time': pd.Timestamp('2026-12-19T10:00:00Z')},
            {'event_id': 'eur-1', 'booking_id': 'eur-booking', 'event_type': 'booking.paid.v1', 'amount_cents': 2000, 'currency_code': 'EUR', 'event_time': pd.Timestamp('2026-12-19T11:00:00Z')},
        ])
        mart = deduplicate_and_aggregate(events)
        self.assertEqual(dict(zip(mart.currency_code, mart.amount_cents)), {'USD': 1000, 'EUR': 2000})
        self.assertEqual(mart.groupby('currency_code').amount_cents.sum().to_dict(), {'EUR': 2000, 'USD': 1000})

    def test_one_booking_cannot_change_currency_between_events(self):
        frame = pd.DataFrame([
            {'event_id': 'same-usd', 'booking_id': 'one-booking', 'event_type': 'booking.paid.v1', 'amount_cents': 100, 'currency_code': 'USD', 'event_time': '2026-12-19T10:00:00Z'},
            {'event_id': 'same-eur', 'booking_id': 'one-booking', 'event_type': 'booking.cancelled.v1', 'amount_cents': 100, 'currency_code': 'EUR', 'event_time': '2026-12-19T11:00:00Z'},
        ])
        valid, rejected = validate_events(frame)
        self.assertTrue(valid.empty)
        self.assertEqual(set(rejected.reject_reasons), {'mixed_currency_for_booking'})

    def test_cdc_event_contract_rejects_invalid_types_and_values(self):
        base = {'schema_version': 2, 'event_id': 'e', 'booking_id': 'b', 'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD',
                'event_time': '2026-12-20T00:00:00Z'}
        self.assertIsNone(_validate_entity(base))
        self.assertEqual(_validate_entity({**base, 'booking_id': ''}), 'missing_booking_id')
        self.assertEqual(_validate_entity({**base, 'event_type': 'refunded'}), 'unsupported_event_type')
        self.assertEqual(_validate_entity({**base, 'amount_cents': -1}), 'negative_amount_cents')
        self.assertEqual(_validate_entity({**base, 'amount_cents': 1.2}), 'invalid_amount_cents')
        self.assertEqual(_validate_entity({**base, 'currency_code': 'XXX'}), 'invalid_currency_code')
        self.assertEqual(_validate_entity({**base, 'event_time': 'not-a-time'}), 'invalid_event_time')
        self.assertEqual(_validate_entity({**base, 'event_time': '2026-12-20T10:00:00'}), 'invalid_event_time')
        self.assertEqual(_validate_entity({**base, 'event_time': 1797760800000}), 'invalid_event_time')


if __name__ == '__main__':
    unittest.main()
