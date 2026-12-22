"""Replay the existing local Debezium topic into a disposable warehouse."""
import argparse
import time
import json
import tempfile
import uuid
from contextlib import closing
from pathlib import Path
from urllib.request import urlopen

import psycopg2
from scripts.e2e_cdc_quality_gate import count_source_sink_mismatches
from scripts.cdc_consumer import ensure_quarantine_schema
from scripts.e2e_gold_fastapi import setting
from scripts.spark_cdc import run, session


def fresh_wal(base, spark, dsn, checkpoint):
    event = 'wal-' + uuid.uuid4().hex
    topic = 'dataforge.public.booking_events'
    with closing(psycopg2.connect(base, dbname='dataforge')) as source:
        source.autocommit = True
        with source.cursor() as writer, closing(psycopg2.connect(dsn)) as sink, sink.cursor() as reader:
            insert = """INSERT INTO public.booking_events
                (event_id,booking_id,event_type,amount_cents,currency_code,event_time)
                VALUES (%s,%s,'paid',125,'EUR',now())"""
            update = 'UPDATE public.booking_events SET amount_cents=250 WHERE event_id=%s AND booking_id=%s'
            delete = 'DELETE FROM public.booking_events WHERE event_id=%s AND booking_id=%s'
            writer.execute(insert, (event, event))
            try:
                for statement, expected, ops in (
                        (None, (125, 'EUR', False), ['c']),
                        (update, (250, 'EUR', False), ['c','u']),
                        (delete, (250, 'EUR', True), ['c','u','d','tombstone'])):
                    if statement:
                        writer.execute(statement, (event, event))
                        assert writer.rowcount == 1
                    deadline = time.monotonic() + 60
                    while True:
                        run(spark, '127.0.0.1:29092', topic, dsn, checkpoint)
                        reader.execute('SELECT amount_cents,currency_code,is_deleted FROM canonical_booking_events WHERE event_id=%s', (event,))
                        observed = reader.fetchone()
                        reader.execute("""SELECT operation, payload->'source'->>'lsn' FROM raw_cdc_events
                                          WHERE event_key->>'event_id'=%s ORDER BY kafka_offset""", (event,))
                        records = reader.fetchall()
                        if observed == expected and [r[0] for r in records] == ops:
                            assert all(lsn and int(lsn)>0 for op,lsn in records if op != 'tombstone')
                            break
                        if time.monotonic() >= deadline:
                            raise RuntimeError((expected, observed, records))
                        time.sleep(1)
            finally:
                writer.execute(delete, (event, event))
    print('PASS fresh WAL insert/update/delete/tombstone and checkpointed Silver')


def main(tmp, fresh=False):
    with urlopen('http://127.0.0.1:8083/connectors/dataforge-booking-cdc/status', timeout=5) as response:
        status = json.load(response)
    assert status['connector']['state'] == 'RUNNING'
    assert status['tasks'] and all(t['state'] == 'RUNNING' for t in status['tasks'])
    base = psycopg2.extensions.make_dsn(host='127.0.0.1', port=55433,
        user=setting('POSTGRES_USER'), password=setting('POSTGRES_PASSWORD'),
        dbname='dataforge_warehouse')
    schema = 'spark_wal_' + uuid.uuid4().hex
    dsn = psycopg2.extensions.make_dsn(base, options='-csearch_path='+schema)
    columns = 'event_id,booking_id,event_type,currency_code,amount_cents,event_time'
    with closing(psycopg2.connect(base, dbname='dataforge')) as db, db.cursor() as c:
        c.execute('SELECT '+columns+' FROM public.booking_events')
        source = set(c.fetchall())
        assert source
    spark = session()
    try:
        with closing(psycopg2.connect(base)) as db, db, db.cursor() as c:
            c.execute('CREATE SCHEMA '+schema)
            for table in ('raw_cdc_events', 'canonical_booking_events'):
                c.execute(f'CREATE TABLE {schema}.{table} (LIKE public.{table} INCLUDING ALL)')
        with closing(psycopg2.connect(dsn)) as db:
            ensure_quarantine_schema(db)
        if fresh:
            fresh_wal(base, spark, dsn, Path(tmp)/'first')
        snapshots = []
        for checkpoint in ('first', 'replay'):
            run(spark, '127.0.0.1:29092', 'dataforge.public.booking_events',
                dsn, Path(tmp)/checkpoint)
            with closing(psycopg2.connect(dsn)) as db, db.cursor() as c:
                c.execute('SELECT '+columns+',is_deleted FROM canonical_booking_events')
                rows = set(c.fetchall())
                mismatches = count_source_sink_mismatches(source, {r[0]: r[1:] for r in rows})
                assert not mismatches, (len(source),len(rows),mismatches)
                assert any(r[-1] for r in rows)
                counts = []
                for table in ('raw_cdc_events','canonical_booking_event_versions','cdc_quarantine_events'):
                    c.execute(f'SELECT count(*),count(DISTINCT (topic,partition_id,kafka_offset)) FROM {table}')
                    count, unique = c.fetchone()
                    assert count == unique and count > 0
                    counts.append(count)
                snapshots.append((rows, counts))
        assert snapshots[0] == snapshots[1]
        print('PASS source matches', len(source), 'raw/versions/quarantine', counts,
              'deleted', sum(r[-1] for r in rows))
    finally:
        with closing(psycopg2.connect(base)) as db, db, db.cursor() as c:
            c.execute('DROP SCHEMA IF EXISTS '+schema+' CASCADE')
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--fresh', action='store_true', help='write and remove a synthetic local booking')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        main(tmp, args.fresh)
