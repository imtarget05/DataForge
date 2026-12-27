"""Isolated four-partition Spark CDC parity with late and mixed-currency events."""
import json
import os
import tempfile
import uuid
from contextlib import closing
from pathlib import Path

import psycopg2
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

from scripts.cdc_consumer import ensure_quarantine_schema
from scripts.e2e_gold_fastapi import setting
from scripts.e2e_spark_cdc import BROKER, gold
from scripts.spark_cdc import run, session


def envelope(index, *, op='c', amount=100, day='08'):
    entity = {
        'event_id': str(index), 'booking_id': 'multi-' + str(index),
        'event_type': 'paid', 'amount_cents': amount,
        'event_time': f'2026-01-{day}T00:00:00Z',
        'schema_version': 2,
        'currency_code': 'USD' if index % 2 == 0 else 'EUR',
    }
    return json.dumps({'op': op, 'before' if op == 'd' else 'after': entity}).encode()


def verify(dsn, *, final):
    with closing(psycopg2.connect(dsn)) as db, db.cursor() as cursor:
        cursor.execute('SELECT partition_id,count(*) FROM raw_cdc_events GROUP BY 1 ORDER BY 1')
        assert cursor.fetchall() == ([(0, 1000), (1, 1000), (2, 1000), (3, 1000)]
                                    if not final else
                                    [(0, 1001), (1, 1002), (2, 1001), (3, 1002)])
        cursor.execute('SELECT reason,count(*) FROM cdc_quarantine_events GROUP BY 1 ORDER BY 1')
        assert cursor.fetchall() == ([] if not final else
                                    [('invalid_json_payload', 1),
                                     ('source_partition_order_ambiguous', 1)])
        cursor.execute('''SELECT (event_time AT TIME ZONE 'UTC')::date::text,
                        currency_code,count(*),sum(amount_cents)
                        FROM canonical_booking_events WHERE NOT is_deleted
                        GROUP BY 1,2 ORDER BY 1,2''')
        assert cursor.fetchall() == (
            [('2026-01-08', 'EUR', 2000, 200000),
             ('2026-01-08', 'USD', 2000, 200000)] if not final else
            [('2026-01-01', 'USD', 1, 350),
             ('2026-01-07', 'EUR', 1, 250),
             ('2026-01-08', 'EUR', 1998, 199800),
             ('2026-01-08', 'USD', 1999, 199900)])


def main(tmp):
    topic = 'spark_multi_' + uuid.uuid4().hex
    base = psycopg2.extensions.make_dsn(
        host='127.0.0.1', port=55433, user=setting('POSTGRES_USER'),
        password=setting('POSTGRES_PASSWORD'), dbname='dataforge_warehouse')
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    spark = session()
    schemas = []
    created = False
    try:
        admin.create_topics([NewTopic(topic, 4, 1)])
        created = True
        for suffix in ('batch', 'stream'):
            schema = topic + suffix
            with closing(psycopg2.connect(base)) as db, db, db.cursor() as cursor:
                cursor.execute('CREATE SCHEMA ' + schema)
                for table in ('raw_cdc_events', 'canonical_booking_events'):
                    cursor.execute(f'CREATE TABLE {schema}.{table} '
                                   f'(LIKE public.{table} INCLUDING ALL)')
            schemas.append(schema)
        batch, stream = [psycopg2.extensions.make_dsn(
            base, options='-csearch_path=' + schema) for schema in schemas]
        for dsn in (batch, stream):
            with closing(psycopg2.connect(dsn)) as db:
                ensure_quarantine_schema(db)

        checkpoint = Path(tmp) / 'checkpoint'
        with closing(KafkaProducer(bootstrap_servers=BROKER, acks='all')) as producer:
            def send(index, partition, **updates):
                producer.send(topic, partition=partition,
                              key=json.dumps({'event_id': str(index)}).encode(),
                              value=envelope(index, **updates))

            for index in range(4000):
                send(index, index % 4)
            producer.flush()
            run(spark, BROKER, topic, stream, checkpoint)
            verify(stream, final=False)
            print('Initial four-partition stream reconciled', flush=True)

            send(0, 0, op='u', amount=350, day='01')
            send(1, 1, op='d')
            send(3, 3, op='u', amount=250, day='07')
            send(4, 3, op='u', amount=999, day='08')
            producer.send(topic, partition=1, key=b'{"event_id":"5"}', value=None)
            producer.send(topic, partition=2, value=b'bad-json')
            producer.flush()

        run(spark, BROKER, topic, stream, checkpoint)
        run(spark, BROKER, topic, batch)
        verify(stream, final=True)
        verify(batch, final=True)
        expected = [('2026-01-01', 'USD', 1, 350),
                    ('2026-01-07', 'EUR', 1, 250),
                    ('2026-01-08', 'EUR', 1998, 199800),
                    ('2026-01-08', 'USD', 1999, 199900)]
        snapshot = gold(stream, expected)
        assert snapshot == gold(batch, expected) == gold(stream, expected)
        print('PASS: four-partition stream/batch/Gold parity', snapshot, flush=True)
    finally:
        spark.stop()
        if created:
            admin.delete_topics([topic])
        admin.close()
        with closing(psycopg2.connect(base)) as db, db, db.cursor() as cursor:
            for schema in schemas:
                cursor.execute('DROP SCHEMA ' + schema + ' CASCADE')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as directory:
        main(directory)
