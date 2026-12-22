import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from scripts import spark_cdc


class SparkCdcRunContractTests(unittest.TestCase):
    def make_stream(self, rows):
        calls = []

        class Batch:
            def repartition(self, *columns):
                calls.append(('repartition', columns))
                return self

            def sortWithinPartitions(self, *columns):
                calls.append(('sortWithinPartitions', columns))
                return self

            def toLocalIterator(self):
                return iter(rows)

        batch = Batch()
        frame = MagicMock()
        frame.select.return_value = frame
        frame.repartition = batch.repartition
        frame.sortWithinPartitions = batch.sortWithinPartitions
        frame.toLocalIterator = batch.toLocalIterator

        class Writer:
            callback = None

            def foreachBatch(self, callback):
                self.callback = callback
                return self

            def trigger(self, **kwargs):
                calls.append(('trigger', kwargs))
                return self

            def option(self, key, value):
                calls.append(('stream_option', key, value))
                return self

            def start(self):
                self.callback(batch, 7)
                return SimpleNamespace(awaitTermination=MagicMock())

        writer = Writer()
        frame.writeStream = writer
        reader = MagicMock()
        reader.format.return_value = reader
        reader.option.return_value = reader
        reader.load.return_value = frame
        spark = SimpleNamespace(read=reader, readStream=reader)
        return spark, frame, reader, batch, calls

    @staticmethod
    def kafka_row(offset):
        import json
        return SimpleNamespace(topic='synthetic-topic', partition=0, offset=offset,
                               key=json.dumps({'event_id': f'event-{offset}'}).encode(),
                               value=json.dumps({'op': 'c', 'after': {
                                   'event_id': f'event-{offset}'}}).encode())

    def test_available_now_uses_bounded_offsets_and_writes_run_marker_after_records(self):
        rows = [self.kafka_row(1), self.kafka_row(2)]
        spark, frame, reader, batch, calls = self.make_stream(rows)
        connection = MagicMock()
        connection.__enter__.return_value = connection
        cursor_context = connection.cursor.return_value
        cursor_context.__enter__.return_value = cursor_context
        persist_order = []
        event_order = []

        def persist(_connection, record):
            persist_order.append(record.offset)
            event_order.append(('persist', record.offset))

        def execute(sql, _parameters=None):
            if 'INSERT INTO spark_cdc_runs' in sql:
                event_order.append(('marker', None))

        with patch('psycopg2.connect', return_value=connection), \
                patch.object(spark_cdc, 'persist', side_effect=persist) as persist_mock:
            cursor_context.execute.side_effect = execute
            spark_cdc.run(spark, '127.0.0.1:29092', 'synthetic-topic',
                          'postgresql://synthetic-unused', checkpoint='/tmp/synthetic-checkpoint')

        self.assertEqual(persist_order, [1, 2])
        self.assertEqual(persist_mock.call_count, 2)
        self.assertIn(('repartition', ('partition',)), calls)
        self.assertIn(('sortWithinPartitions', ('partition', 'offset')), calls)
        options = [call.args for call in reader.option.call_args_list]
        self.assertIn(('startingOffsets', 'earliest'), options)
        self.assertIn(('failOnDataLoss', 'true'), options)
        self.assertIn(('maxOffsetsPerTrigger', 5000), options)
        self.assertEqual(cursor_context.execute.call_count, 2)
        self.assertIn(('persist', 1), event_order)
        self.assertIn(('persist', 2), event_order)
        self.assertEqual(event_order[-1], ('marker', None))
        self.assertIn(('trigger', {'availableNow': True}), calls)

    def test_batch_failure_does_not_write_completed_batch_marker(self):
        rows = [self.kafka_row(1), self.kafka_row(2)]
        spark, _frame, _reader, _batch, _calls = self.make_stream(rows)
        connection = MagicMock()
        connection.__enter__.return_value = connection
        cursor_context = connection.cursor.return_value
        cursor_context.__enter__.return_value = cursor_context
        attempts = []

        def persist(_connection, record):
            attempts.append(record.offset)
            if record.offset == 2:
                raise RuntimeError('synthetic_sink_failure')

        with patch('psycopg2.connect', return_value=connection), \
                patch.object(spark_cdc, 'persist', side_effect=persist), \
                self.assertRaisesRegex(RuntimeError, 'synthetic_sink_failure'):
            spark_cdc.run(spark, '127.0.0.1:29092', 'synthetic-topic',
                          'postgresql://synthetic-unused')

        self.assertEqual(attempts, [1, 2])
        cursor_context.execute.assert_not_called()


if __name__ == '__main__':
    unittest.main()
