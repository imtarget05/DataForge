"""Fresh Debezium WAL and Spark replay in disposable source/sink resources."""
import json
import io
import os
import tempfile
import time
import uuid
from contextlib import closing
from contextlib import redirect_stdout
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import psycopg2
from kafka.admin import KafkaAdminClient

from scripts.cdc_consumer import ensure_quarantine_schema
from scripts.cdc_schema_alert import emit_pending
from scripts.e2e_gold_fastapi import setting
from scripts.e2e_spark_cdc import BROKER, gold
from scripts.spark_cdc import run, session

CONNECT = 'http://127.0.0.1:8083'


def api(path, method='GET', body=None):
    request = Request(CONNECT + path, method=method,
                      data=json.dumps(body).encode() if body is not None else None,
                      headers={'Content-Type': 'application/json'})
    with urlopen(request, timeout=15) as response:
        payload = response.read()
        return json.loads(payload) if payload else None


def source_dsn(database):
    return psycopg2.extensions.make_dsn(
        host='127.0.0.1', port=55433, user=setting('POSTGRES_USER'),
        password=setting('POSTGRES_PASSWORD'), dbname=database)


def wait_for(predicate, message, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except HTTPError as error:
            if error.code not in (404, 409, 503):
                raise
        time.sleep(1)
    raise TimeoutError(message)


def sink_state(dsn, topic):
    with closing(psycopg2.connect(dsn)) as db, db.cursor() as cursor:
        cursor.execute('''SELECT event_id,amount_cents,currency_code,is_deleted
                          FROM canonical_booking_events ORDER BY event_id''')
        rows = cursor.fetchall()
        cursor.execute('''SELECT operation,payload->'source'->>'lsn'
                          FROM raw_cdc_events WHERE topic=%s ORDER BY kafka_offset''',
                       (topic,))
        operations = cursor.fetchall()
        cursor.execute('SELECT count(*) FROM cdc_quarantine_events')
        quarantine = cursor.fetchone()[0]
        cursor.execute('''SELECT count(*),count(DISTINCT (topic,partition_id,kafka_offset))
                          FROM raw_cdc_events''')
        positions = cursor.fetchone()
        return rows, operations, quarantine, positions


def main(tmp):
    suffix = uuid.uuid4().hex[:12]
    database = 'df_drill_' + suffix
    schema = 'df_drill_' + suffix
    connector = 'df-drill-' + suffix
    prefix = 'dfdrill' + suffix
    topic = prefix + '.public.booking_events'
    slot = 'df_drill_' + suffix
    publication = 'df_drill_pub_' + suffix
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    spark = None
    created_db = created_connector = created_schema = False
    try:
        with closing(psycopg2.connect(source_dsn('postgres'))) as db:
            db.autocommit = True
            with db.cursor() as cursor:
                cursor.execute('CREATE DATABASE ' + database)
        created_db = True
        with closing(psycopg2.connect(source_dsn(database))) as db, db, db.cursor() as cursor:
            cursor.execute('''CREATE TABLE public.booking_events (
                event_id text PRIMARY KEY, booking_id text NOT NULL,
                event_type text NOT NULL, amount_cents bigint NOT NULL,
                event_time timestamptz NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now())''')
            cursor.execute('ALTER TABLE public.booking_events REPLICA IDENTITY FULL')
            cursor.execute('''INSERT INTO public.booking_events
                (event_id,booking_id,event_type,amount_cents,event_time) VALUES
                ('a','a','paid',100,'2026-01-08T00:00:00Z'),
                ('b','b','paid',200,'2026-01-08T00:00:00Z')''')
        config = {
            'connector.class':'io.debezium.connector.postgresql.PostgresConnector',
            'database.hostname':'postgres', 'database.port':'5432',
            'database.user':setting('POSTGRES_USER'),
            'database.password':setting('POSTGRES_PASSWORD'),
            'database.dbname':database, 'topic.prefix':prefix,
            'plugin.name':'pgoutput', 'slot.name':slot,
            'publication.name':publication, 'publication.autocreate.mode':'filtered',
            'table.include.list':'public.booking_events', 'snapshot.mode':'initial',
            'tombstones.on.delete':'true', 'include.schema.changes':'false',
            'key.converter':'org.apache.kafka.connect.json.JsonConverter',
            'key.converter.schemas.enable':'false',
            'value.converter':'org.apache.kafka.connect.json.JsonConverter',
            'value.converter.schemas.enable':'false',
        }
        api('/connectors', 'POST', {'name':connector, 'config':config})
        created_connector = True
        wait_for(lambda: api('/connectors/' + connector + '/status')['connector']['state'] == 'RUNNING'
                 and all(task['state'] == 'RUNNING' for task in
                         api('/connectors/' + connector + '/status')['tasks']),
                 'isolated Debezium connector did not start')
        wait_for(lambda: topic in admin.list_topics(), 'isolated Kafka topic missing')

        warehouse = source_dsn('dataforge_warehouse')
        dsn = psycopg2.extensions.make_dsn(warehouse,
                                           options='-csearch_path=' + schema)
        with closing(psycopg2.connect(warehouse)) as db, db, db.cursor() as cursor:
            cursor.execute('CREATE SCHEMA ' + schema)
            for table in ('raw_cdc_events', 'canonical_booking_events'):
                cursor.execute(f'CREATE TABLE {schema}.{table} '
                               f'(LIKE public.{table} INCLUDING ALL)')
        created_schema = True
        with closing(psycopg2.connect(dsn)) as db:
            ensure_quarantine_schema(db)
        spark = session()
        first = Path(tmp) / 'first'

        def snapshot_ready():
            run(spark, BROKER, topic, dsn, first)
            return len(sink_state(dsn, topic)[0]) == 2

        wait_for(snapshot_ready, 'initial source snapshot missing')
        print('Fresh source snapshot accepted', flush=True)
        with closing(psycopg2.connect(source_dsn(database))) as db, db, db.cursor() as cursor:
            cursor.execute("ALTER TABLE public.booking_events ADD COLUMN currency_code text NOT NULL DEFAULT 'USD'")
            cursor.execute("UPDATE public.booking_events SET amount_cents=150,updated_at=now() WHERE event_id='a'")
            cursor.execute('''INSERT INTO public.booking_events
                (event_id,booking_id,event_type,amount_cents,currency_code,event_time)
                VALUES ('c','c','paid',300,'EUR','2026-01-08T00:00:00Z')''')
            cursor.execute("DELETE FROM public.booking_events WHERE event_id='b'")

        expected = [('a',150,'USD',False), ('b',200,'USD',True),
                    ('c',300,'EUR',False)]

        def wal_ready():
            run(spark, BROKER, topic, dsn, first)
            rows, operations, quarantine, positions = sink_state(dsn, topic)
            return (rows == expected and len(operations) >= 6 and
                    quarantine == 0 and positions[0] == positions[1])

        wait_for(wal_ready, 'fresh WAL update/insert/delete did not reconcile')
        before = sink_state(dsn, topic)
        assert [op for op, _ in before[1]].count('tombstone') == 1
        assert {op for op, _ in before[1]} == {'r', 'u', 'c', 'd', 'tombstone'}
        assert all(lsn and int(lsn) > 0 for op, lsn in before[1]
                   if op in ('c', 'u', 'd'))
        run(spark, BROKER, topic, dsn, Path(tmp) / 'replay')
        assert sink_state(dsn, topic) == before
        expected_gold = [('2026-01-08','EUR',1,300),
                         ('2026-01-08','USD',1,150)]
        snapshot = gold(dsn, expected_gold)
        assert snapshot == gold(dsn, expected_gold)

        # Restart only this disposable connector and its task. The next WAL
        # event must still arrive; source offsets cannot be inferred from a
        # RUNNING status alone.
        restart = Request(CONNECT + '/connectors/' + connector +
                          '/restart?includeTasks=true&onlyFailed=false', method='POST')
        with urlopen(restart, timeout=15) as response:
            assert response.status == 202, 'connector/task restart was not accepted'
            restart_state = json.load(response)
        assert restart_state['name'] == connector
        wait_for(lambda: api('/connectors/' + connector + '/status')['connector']['state'] == 'RUNNING'
                 and all(task['state'] == 'RUNNING' for task in
                         api('/connectors/' + connector + '/status')['tasks']),
                 'isolated Debezium connector did not restart')

        with closing(psycopg2.connect(source_dsn(database))) as db, db, db.cursor() as cursor:
            cursor.execute('ALTER TABLE public.booking_events ADD COLUMN upstream_note text')
            cursor.execute('''INSERT INTO public.booking_events
                (event_id,booking_id,event_type,amount_cents,currency_code,event_time,upstream_note)
                VALUES ('d','d','paid',400,'EUR','2026-01-08T00:00:00Z','unreviewed')''')

        def incompatible_quarantined():
            run(spark, BROKER, topic, dsn, first)
            rows, operations, quarantine, positions = sink_state(dsn, topic)
            return (rows == expected and len(operations) == 7 and
                    quarantine == 1 and positions == (7, 7))

        wait_for(incompatible_quarantined, 'unexpected source field was not quarantined')
        with closing(psycopg2.connect(dsn)) as db, db.cursor() as cursor:
            cursor.execute('SELECT reason FROM cdc_quarantine_events')
            assert cursor.fetchall() == [('additional_properties_not_allowed',)]
        def failed_output(*_args, **_kwargs):
            raise RuntimeError('synthetic_log_sink_failure')

        try:
            emit_pending(dsn, output=failed_output)
        except RuntimeError as error:
            assert str(error) == 'synthetic_log_sink_failure'
        else:
            raise AssertionError('alert sink failure was not propagated')
        alerts = io.StringIO()
        with redirect_stdout(alerts):
            assert emit_pending(dsn) == 1
            assert emit_pending(dsn) == 0
        event = json.loads(alerts.getvalue().strip())
        assert event['alert'] == 'cdc_schema_incompatible'
        assert event['reason'] == 'additional_properties_not_allowed'
        assert len(event['alert_id']) == 64
        assert 'payload' not in event
        run(spark, BROKER, topic, dsn, Path(tmp) / 'replay')
        assert sink_state(dsn, topic)[3] == (7, 7)
        assert snapshot == gold(dsn, expected_gold)
        print('PASS isolated Debezium snapshot/WAL/connector-restart/schema/replay/quarantine/Gold',
              {'raw':7, 'quarantine':1, 'facts':snapshot['facts'][0],
               'gold':snapshot['gold'][0]}, flush=True)
    finally:
        def remove_connector():
            try:
                api('/connectors/' + connector, 'DELETE')
            except HTTPError as error:
                if error.code != 404:
                    raise

        def remove_schema():
            with closing(psycopg2.connect(source_dsn('dataforge_warehouse'))) as db, db, db.cursor() as cursor:
                cursor.execute('DROP SCHEMA ' + schema + ' CASCADE')

        def remove_database():
            with closing(psycopg2.connect(source_dsn('postgres'))) as db:
                db.autocommit = True
                with db.cursor() as cursor:
                    cursor.execute('DROP DATABASE ' + database + ' WITH (FORCE)')

        def remove_slot():
            def inactive():
                with closing(psycopg2.connect(source_dsn('postgres'))) as db, db.cursor() as cursor:
                    cursor.execute('SELECT active FROM pg_replication_slots WHERE slot_name=%s',
                                   (slot,))
                    row = cursor.fetchone()
                    return row is None or row == (False,)

            wait_for(inactive, 'isolated replication slot remained active', seconds=30)
            with closing(psycopg2.connect(source_dsn('postgres'))) as db:
                db.autocommit = True
                with db.cursor() as cursor:
                    cursor.execute('SELECT 1 FROM pg_replication_slots WHERE slot_name=%s',
                                   (slot,))
                    if cursor.fetchone():
                        cursor.execute('SELECT pg_drop_replication_slot(%s)', (slot,))

        def remove_topic():
            if topic in admin.list_topics():
                admin.delete_topics([topic])

        cleanup = [
            ('spark', spark.stop if spark is not None else None),
            ('connector', remove_connector if created_connector else None),
            ('schema', remove_schema if created_schema else None),
            ('slot', remove_slot if created_connector else None),
            ('database', remove_database if created_db else None),
            ('topic', remove_topic), ('kafka_admin', admin.close),
        ]
        failures = []
        for name, action in cleanup:
            if action is None:
                continue
            try:
                action()
            except Exception as error:
                failures.append((name, type(error).__name__))
        if failures:
            raise RuntimeError('isolated_cleanup_failed: ' + repr(failures))


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as directory:
        main(directory)
