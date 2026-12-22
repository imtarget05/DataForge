"""Live insert/update/delete, sink replay and idempotent Kafka offset E2E."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from uuid import uuid4

import psycopg2
from kafka import KafkaProducer
from kafka.serializer import SerializeWrapper

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCE_URL = os.getenv('DATAFORGE_CDC_SOURCE_URL', 'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge')
SINK_URL = os.getenv('DATAFORGE_CDC_SINK_URL', 'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge_warehouse')
CONNECT_URL = os.getenv('DEBEZIUM_CONNECT_URL', 'http://127.0.0.1:8083')


def process_one() -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, os.path.join(ROOT, 'scripts/cdc_consumer.py'), '--max-records', '1'],
                          cwd=ROOT, capture_output=True, text=True, timeout=60)


def assert_sink(cursor, event_id, amount, is_deleted):
    cursor.execute('SELECT amount_cents, is_deleted FROM canonical_booking_events WHERE event_id=%s', (event_id,))
    row = cursor.fetchone()
    if row != (amount, is_deleted):
        raise AssertionError(f'{event_id}: expected {(amount, is_deleted)}, got {row}')


def main():
    status_url = f'{CONNECT_URL}/connectors/dataforge-booking-cdc/status'
    deadline = time.monotonic() + 30
    while True:
        try:
            with urllib.request.urlopen(status_url, timeout=3) as response:
                status = json.loads(response.read())
            if status['connector']['state'] == 'RUNNING' and status['tasks'][0]['state'] == 'RUNNING':
                break
        except Exception:
            pass
        if time.monotonic() >= deadline:
            raise TimeoutError('Debezium connector did not become RUNNING')
        time.sleep(1)

    now = datetime.now(timezone.utc)
    event_id = f'e2e-{uuid4().hex}'
    crash_id = f'e2e-{uuid4().hex}'
    quarantine_id = f'e2e-bad-{uuid4().hex}'
    with psycopg2.connect(SOURCE_URL) as source, psycopg2.connect(SINK_URL) as sink:
        with source.cursor() as cursor:
            cursor.execute('INSERT INTO booking_events(event_id,booking_id,event_type,amount_cents,event_time) VALUES (%s,%s,%s,%s,%s)',
                           (event_id, f'trip-{event_id}', 'paid', 91000, now))
        source.commit()
        result = process_one()
        if result.returncode:
            raise RuntimeError(result.stderr)
        with sink.cursor() as cursor:
            assert_sink(cursor, event_id, 91000, False)

        with source.cursor() as cursor:
            cursor.execute('UPDATE booking_events SET amount_cents=93500,updated_at=now() WHERE event_id=%s', (event_id,))
        source.commit()
        result = process_one()
        if result.returncode:
            raise RuntimeError(result.stderr)
        with sink.cursor() as cursor:
            assert_sink(cursor, event_id, 93500, False)

        with source.cursor() as cursor:
            cursor.execute('DELETE FROM booking_events WHERE event_id=%s', (event_id,))
        source.commit()
        result = process_one()
        if result.returncode:
            raise RuntimeError(result.stderr)
        with sink.cursor() as cursor:
            assert_sink(cursor, event_id, 93500, True)
        result = process_one()  # consume Debezium's compaction tombstone too
        if result.returncode:
            raise RuntimeError(result.stderr)

        producer = KafkaProducer(
            bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:29092'),
            key_serializer=SerializeWrapper(lambda value: json.dumps(value).encode()),
            value_serializer=SerializeWrapper(lambda value: json.dumps(value).encode()),
        )
        schema_fixtures = [
            {'schema_version': 1, 'event_id': f'{quarantine_id}-v1', 'booking_id': f'trip-{quarantine_id}-v1', 'event_type': 'paid', 'amount_cents': 1200, 'event_time': now.isoformat()},
            {'schema_version': 2, 'event_id': f'{quarantine_id}-v2', 'booking_id': f'trip-{quarantine_id}-v2', 'event_type': 'paid', 'amount_cents': 2300, 'currency_code': 'EUR', 'event_time': now.isoformat()},
        ]
        for entity in schema_fixtures:
            producer.send('dataforge.public.booking_events', key={'event_id': entity['event_id']}, value={
                'before': None, 'after': entity, 'op': 'c',
            }).get(timeout=10)
            result = process_one()
            if result.returncode:
                raise RuntimeError(result.stderr)
        with sink.cursor() as cursor:
            cursor.execute('SELECT event_id,currency_code FROM canonical_booking_events WHERE event_id IN (%s,%s) ORDER BY event_id',
                           (schema_fixtures[0]['event_id'], schema_fixtures[1]['event_id']))
            schema_rows = cursor.fetchall()
        expected_schema_rows = [(schema_fixtures[0]['event_id'], 'USD'), (schema_fixtures[1]['event_id'], 'EUR')]
        if schema_rows != expected_schema_rows:
            raise AssertionError(f'v1/v2 contract normalization failed: {schema_rows}')

        invalid_events = [
            ('missing_booking_id', {'event_id': quarantine_id, 'booking_id': '', 'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD', 'event_time': now.isoformat()}),
            ('invalid_amount_cents', {'event_id': f'{quarantine_id}-amount', 'booking_id': f'trip-{quarantine_id}-amount', 'event_type': 'paid', 'amount_cents': 'NaN', 'currency_code': 'USD', 'event_time': now.isoformat()}),
            ('unsupported_event_type', {'event_id': f'{quarantine_id}-type', 'booking_id': f'trip-{quarantine_id}-type', 'event_type': 17, 'amount_cents': 100, 'currency_code': 'USD', 'event_time': now.isoformat()}),
            ('invalid_event_time', {'event_id': f'{quarantine_id}-time', 'booking_id': f'trip-{quarantine_id}-time', 'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD', 'event_time': 'not-a-time'}),
            ('invalid_currency_code', {'event_id': f'{quarantine_id}-currency', 'booking_id': f'trip-{quarantine_id}-currency', 'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'XXX', 'event_time': now.isoformat()}),
            ('missing_event_id', {'booking_id': f'trip-{quarantine_id}-missing-id', 'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD', 'event_time': now.isoformat()}),
            ('unsupported_schema_version', {'schema_version': 3, 'event_id': f'{quarantine_id}-schema', 'booking_id': f'trip-{quarantine_id}-schema', 'event_type': 'paid', 'amount_cents': 100, 'currency_code': 'USD', 'event_time': now.isoformat()}),
        ]
        for expected_reason, entity in invalid_events:
            key = {'event_id': entity['event_id']} if 'event_id' in entity else None
            producer.send('dataforge.public.booking_events', key=key, value={
                'before': None, 'after': entity, 'op': 'c',
            }).get(timeout=10)
            quarantined = process_one()
            if quarantined.returncode:
                raise RuntimeError(quarantined.stderr)
        producer.close()
        with sink.cursor() as cursor:
            observed = []
            canonical_counts = []
            for expected_reason, entity in invalid_events:
                if 'event_id' in entity:
                    cursor.execute('SELECT reason FROM cdc_quarantine_events WHERE payload->\'after\'->>\'event_id\'=%s', (entity['event_id'],))
                    reason_row = cursor.fetchone()
                    cursor.execute('SELECT count(*) FROM canonical_booking_events WHERE event_id=%s', (entity['event_id'],))
                else:
                    cursor.execute('SELECT reason FROM cdc_quarantine_events WHERE payload->\'after\'->>\'booking_id\'=%s ORDER BY kafka_offset DESC LIMIT 1', (entity['booking_id'],))
                    reason_row = cursor.fetchone()
                    cursor.execute('SELECT count(*) FROM canonical_booking_events WHERE booking_id=%s', (entity['booking_id'],))
                observed.append(reason_row[0] if reason_row else None)
                canonical_counts.append(cursor.fetchone()[0])
        expected_reasons = [reason for reason, _ in invalid_events]
        if observed != expected_reasons or any(canonical_counts):
            raise AssertionError(f'Invalid CDC events escaped the quality gate: expected={expected_reasons}, observed={observed}, canonical={canonical_counts}')

        mixed_booking_id = f'trip-mixed-{uuid4().hex}'
        mixed_event_id = f'{quarantine_id}-mixed-currency'
        usd_event = {'event_id': mixed_event_id, 'booking_id': mixed_booking_id, 'event_type': 'paid', 'amount_cents': 1200, 'currency_code': 'USD', 'event_time': now.isoformat()}
        eur_update = {**usd_event, 'amount_cents': 1100, 'currency_code': 'EUR'}
        for event, operation, before in (
            (usd_event, 'c', None),
            (eur_update, 'u', usd_event),
        ):
            producer = KafkaProducer(
                bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:29092'),
                key_serializer=SerializeWrapper(lambda value: json.dumps(value).encode()),
                value_serializer=SerializeWrapper(lambda value: json.dumps(value).encode()),
            )
            producer.send('dataforge.public.booking_events', key={'event_id': event['event_id']}, value={
                'before': before, 'after': event, 'op': operation,
            }).get(timeout=10)
            producer.close()
            result = process_one()
            if result.returncode:
                raise RuntimeError(result.stderr)
        with sink.cursor() as cursor:
            cursor.execute('SELECT count(*) FROM canonical_booking_events WHERE booking_id=%s', (mixed_booking_id,))
            mixed_canonical_count = cursor.fetchone()[0]
            cursor.execute('''SELECT reason FROM cdc_quarantine_events
                WHERE payload->'after'->>'event_id'=%s''', (mixed_event_id,))
            mixed_reason = cursor.fetchone()
        if mixed_canonical_count != 1 or mixed_reason != ('mixed_currency_for_booking',):
            raise AssertionError(f'Mixed currency entered one booking: canonical={mixed_canonical_count}, reason={mixed_reason}')

        with source.cursor() as cursor:
            cursor.execute('INSERT INTO booking_events(event_id,booking_id,event_type,amount_cents,event_time) VALUES (%s,%s,%s,%s,%s)',
                           (crash_id, f'trip-{crash_id}', 'paid', 88000, now))
        source.commit()
        crash = subprocess.run([sys.executable, os.path.join(ROOT, 'scripts/cdc_consumer.py'), '--crash-after-sink'],
                               cwd=ROOT, capture_output=True, text=True, timeout=60)
        if crash.returncode != 97 or 'INJECTED_CRASH' not in crash.stdout:
            raise AssertionError(f'Expected injected post-sink crash, got {crash.returncode}: {crash.stdout} {crash.stderr}')
        with sink.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM raw_cdc_events WHERE payload->'after'->>'event_id'=%s", (crash_id,))
            before_replay = cursor.fetchone()[0]
        replay = process_one()
        if replay.returncode:
            raise RuntimeError(replay.stderr)
        with sink.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM raw_cdc_events WHERE payload->'after'->>'event_id'=%s", (crash_id,))
            after_replay = cursor.fetchone()[0]
            assert_sink(cursor, crash_id, 88000, False)
        if before_replay != 1 or after_replay != 1:
            raise AssertionError(f'replay duplicated raw WAL event: {before_replay} -> {after_replay}')
    print(json.dumps({'result': 'PASS', 'insert_update_delete': True, 'post_sink_crash_replay': True,
                      'invalid_events_quarantined': observed + ['mixed_currency_for_booking'], 'schema_v1_v2_normalized': schema_rows,
                      'raw_event_count_after_replay': after_replay, 'source_event_id': event_id,
                      'replay_event_id': crash_id, 'connector': status['connector']['state']}))


if __name__ == '__main__':
    main()
