"""Kafka-to-PostgreSQL sink; commits Kafka offsets only after sink transaction."""
from __future__ import annotations

import argparse
import base64
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import Json
from kafka import KafkaConsumer
from kafka.serializer import DeserializeWrapper
from kafka.structs import OffsetAndMetadata, TopicPartition


RFC3339_DATETIME = re.compile(
    r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$'
)
INVALID_JSON_MARKER = '__dataforge_invalid_json_base64__'
MAX_AMOUNT_CENTS = 2**63 - 1
MAX_JSON_NESTING = 256


def _has_excessive_json_nesting(value: str) -> bool:
    """Bound parser work consistently across Python JSON decoder versions."""
    depth = 0
    in_string = False
    escaped = False
    for character in value:
        if in_string:
            if escaped:
                escaped = False
            elif character == '\\':
                escaped = True
            elif character == '"':
                in_string = False
            continue
        if character == '"':
            in_string = True
        elif character in '[{':
            depth += 1
            if depth > MAX_JSON_NESTING:
                return True
        elif character in '}]' and depth:
            depth -= 1
    return False


def _deserialize_json(value):
    """Decode Kafka JSON while preserving malformed bytes for quarantine."""
    if value is None:
        return None
    try:
        decoded = value.decode('utf-8')
        if _has_excessive_json_nesting(decoded):
            return {INVALID_JSON_MARKER: base64.b64encode(value).decode('ascii')}
        return json.loads(decoded)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
        return {INVALID_JSON_MARKER: base64.b64encode(value).decode('ascii')}


def _timestamp(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
    return datetime.fromisoformat(str(value).replace('Z', '+00:00'))


def normalize_booking_image(payload, entity):
    """Map the two known PostgreSQL row layouts after storing the raw envelope."""
    source = payload.get('source')
    if not isinstance(source, dict) or not isinstance(entity, dict):
        return entity
    if (source.get('connector'), source.get('schema'), source.get('table')) != (
            'postgresql', 'public', 'booking_events'):
        return entity
    image = entity.copy()
    image.pop('updated_at', None)
    if 'currency_code' in image:
        image.setdefault('schema_version', 2)
    return image


def persist(connection, record):
    payload = record.value
    key = record.key
    key_event_id = key.get('event_id') if isinstance(key, dict) else None
    event_id_key_mismatch = False
    if payload is None:
        operation = 'tombstone'
        after = before = None
        event_id = key_event_id
    elif isinstance(payload, dict) and INVALID_JSON_MARKER in payload:
        operation = 'invalid_json'
        after = before = None
        event_id = key_event_id
    elif not isinstance(payload, dict):
        operation = 'invalid_envelope'
        after = before = None
        event_id = key_event_id
    else:
        operation = payload.get('op', 'unknown')
        after, before = payload.get('after'), payload.get('before')
        entity = before if operation == 'd' else after
        entity = entity or {}
        entity_event_id = entity.get('event_id') if isinstance(entity, dict) else None
        event_id_key_mismatch = (key_event_id is not None and entity_event_id is not None and
                                 key_event_id != entity_event_id)
        event_id = entity_event_id or key_event_id
    with connection:
        with connection.cursor() as cursor:
            cursor.execute(
                '''INSERT INTO raw_cdc_events(topic, partition_id, kafka_offset, event_key, payload, operation)
                   VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING''',
                (record.topic, record.partition, record.offset, Json(key) if key is not None else None,
                 Json(payload) if payload is not None else None, operation),
            )
            if cursor.rowcount == 0:
                cursor.execute(
                    '''SELECT event_key IS NOT DISTINCT FROM %s::jsonb,
                              payload IS NOT DISTINCT FROM %s::jsonb,
                              operation IS NOT DISTINCT FROM %s
                         FROM raw_cdc_events
                        WHERE topic=%s AND partition_id=%s AND kafka_offset=%s''',
                    (Json(key) if key is not None else None,
                     Json(payload) if payload is not None else None, operation,
                     record.topic, record.partition, record.offset),
                )
                existing = cursor.fetchone()
                if existing is None:
                    raise RuntimeError('raw_cdc_coordinate_conflict_unresolved')
                if not all(existing):
                    # Keep only the safe source coordinate and reason in the
                    # quarantine record; the original envelope is already in
                    # the raw table under this coordinate.
                    _quarantine(cursor, record, 'source_position_payload_mismatch', None)
                return
            if operation == 'tombstone':
                if not event_id:
                    _quarantine(cursor, record, 'missing_event_id', payload)
                return
            if operation == 'invalid_json':
                _quarantine(cursor, record, 'invalid_json_payload', payload)
                return
            if not isinstance(payload, dict):
                _quarantine(cursor, record, 'invalid_payload_shape', payload)
                return
            if operation not in ('c', 'u', 'd', 'r') or not event_id:
                reason = 'unsupported_operation' if operation not in ('c', 'u', 'd', 'r', 'tombstone') else 'missing_event_id'
                _quarantine(cursor, record, reason, payload)
                return
            entity = before if operation == 'd' else after
            if not entity:
                _quarantine(cursor, record, 'missing_before_or_after_image', payload)
                return
            if event_id_key_mismatch:
                _quarantine(cursor, record, 'event_id_key_mismatch', payload)
                return
            entity = normalize_booking_image(payload, entity)
            reason = _validate_entity(entity)
            currency_code = (entity.get('currency_code') or 'USD') if not reason else None
            if not reason and entity.get('booking_id'):
                cursor.execute(
                    '''SELECT 1 FROM canonical_booking_events
                        WHERE booking_id=%s AND NOT is_deleted
                          AND currency_code IS DISTINCT FROM %s LIMIT 1''',
                    (entity['booking_id'], currency_code),
                )
                if cursor.fetchone():
                    reason = 'mixed_currency_for_booking'
            if reason:
                _quarantine(cursor, record, reason, payload)
                return
            cursor.execute(
                '''INSERT INTO canonical_booking_events
                     (event_id, booking_id, event_type, amount_cents, currency_code, event_time, is_deleted, source_partition, source_offset)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (event_id) DO UPDATE SET
                     booking_id=COALESCE(EXCLUDED.booking_id, canonical_booking_events.booking_id),
                     event_type=COALESCE(EXCLUDED.event_type, canonical_booking_events.event_type),
                     amount_cents=COALESCE(EXCLUDED.amount_cents, canonical_booking_events.amount_cents),
                     currency_code=COALESCE(EXCLUDED.currency_code, canonical_booking_events.currency_code),
                     event_time=COALESCE(EXCLUDED.event_time, canonical_booking_events.event_time),
                     is_deleted=EXCLUDED.is_deleted, source_partition=EXCLUDED.source_partition,
                     source_offset=EXCLUDED.source_offset, updated_at=now()
                   WHERE canonical_booking_events.source_partition = EXCLUDED.source_partition
                     AND canonical_booking_events.source_offset < EXCLUDED.source_offset''',
                (event_id, entity.get('booking_id'), entity.get('event_type'), entity.get('amount_cents'), currency_code,
                 _timestamp(entity.get('event_time')), operation == 'd', record.partition, record.offset),
            )
            if cursor.rowcount == 1:
                cursor.execute(
                    '''INSERT INTO canonical_booking_event_versions
                         (topic, partition_id, kafka_offset, event_id, booking_id, event_type,
                          amount_cents, currency_code, event_time, is_deleted)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                       ON CONFLICT (topic, partition_id, kafka_offset) DO NOTHING''',
                    (record.topic, record.partition, record.offset, event_id,
                     entity.get('booking_id'), entity.get('event_type'), entity.get('amount_cents'),
                     currency_code, _timestamp(entity.get('event_time')), operation == 'd'),
                )
            else:
                # Kafka offsets are ordered only within one partition. If an
                # event key moved partitions, do not silently discard the new
                # state or guess which offset is newer; retain only a safe
                # coordinate/reason in quarantine for explicit reconciliation.
                cursor.execute(
                    '''SELECT source_partition FROM canonical_booking_events
                        WHERE event_id=%s''', (event_id,))
                current = cursor.fetchone()
                if current is None:
                    raise RuntimeError('canonical_source_position_conflict_unresolved')
                current_partition = (current.get('source_partition')
                                     if isinstance(current, dict) else current[0])
                if current_partition != record.partition:
                    _quarantine(cursor, record, 'source_partition_order_ambiguous', None)


def persist_and_commit(connection, consumer, record, after_persist=None):
    """Commit one Kafka offset only after its database transaction succeeds."""
    persist(connection, record)
    if after_persist is not None:
        after_persist()
    partition = TopicPartition(record.topic, record.partition)
    consumer.commit({partition: OffsetAndMetadata(record.offset + 1, '')}, timeout_ms=10000)


def _validate_entity(entity):
    if not isinstance(entity, dict):
        return 'invalid_entity_shape'
    if 'schema_version' not in entity and 'currency_code' in entity:
        return 'schema_version_required_for_v2'
    version = entity.get('schema_version', 1)
    if type(version) is not int or version not in (1, 2):
        return 'unsupported_schema_version'
    if version == 1 and 'currency_code' in entity:
        return 'schema_version_field_mismatch'
    allowed_fields = {'event_id', 'booking_id', 'event_type', 'amount_cents', 'event_time'}
    if 'schema_version' in entity:
        allowed_fields.add('schema_version')
    if version == 2:
        allowed_fields.add('currency_code')
    if set(entity) - allowed_fields:
        return 'additional_properties_not_allowed'
    if not isinstance(entity.get('event_id'), str) or not entity['event_id'].strip():
        return 'missing_event_id'
    if not isinstance(entity.get('booking_id'), str) or not entity['booking_id'].strip():
        return 'missing_booking_id'
    if entity.get('event_type') not in ('paid', 'cancelled'):
        return 'unsupported_event_type'
    if version == 2 and entity.get('currency_code') not in ('USD', 'EUR'):
        return 'invalid_currency_code'
    amount = entity.get('amount_cents')
    if isinstance(amount, bool) or not isinstance(amount, int):
        return 'invalid_amount_cents'
    if amount < 0:
        return 'negative_amount_cents'
    if amount > MAX_AMOUNT_CENTS:
        return 'amount_out_of_range'
    event_time = entity.get('event_time')
    if event_time is None:
        return 'missing_event_time'
    if not isinstance(event_time, str) or not RFC3339_DATETIME.fullmatch(event_time):
        return 'invalid_event_time'
    try:
        parsed_event_time = _timestamp(event_time)
        if parsed_event_time is None or parsed_event_time.utcoffset() is None:
            return 'invalid_event_time'
    except (TypeError, ValueError, OverflowError):
        return 'invalid_event_time'
    return None


def _quarantine(cursor, record, reason, payload):
    cursor.execute(
        '''INSERT INTO cdc_quarantine_events(topic, partition_id, kafka_offset, reason, payload)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (topic, partition_id, kafka_offset) DO UPDATE
             SET reason=EXCLUDED.reason, payload=NULL
           WHERE EXCLUDED.reason='source_position_payload_mismatch' ''',
        (record.topic, record.partition, record.offset, reason, Json(payload) if payload is not None else None),
    )


def ensure_quarantine_schema(connection):
    with connection:
        with connection.cursor() as cursor:
            cursor.execute('''CREATE TABLE IF NOT EXISTS cdc_quarantine_events (
                topic text NOT NULL, partition_id integer NOT NULL, kafka_offset bigint NOT NULL,
                reason text NOT NULL, payload jsonb, quarantined_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (topic, partition_id, kafka_offset)
            )''')
            cursor.execute('''CREATE TABLE IF NOT EXISTS canonical_booking_event_versions (
                topic text NOT NULL, partition_id integer NOT NULL, kafka_offset bigint NOT NULL,
                event_id text NOT NULL, booking_id text, event_type text, amount_cents bigint,
                currency_code text NOT NULL DEFAULT 'USD' CHECK (currency_code IN ('USD','EUR')),
                event_time timestamptz, is_deleted boolean NOT NULL DEFAULT false,
                visible_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (topic, partition_id, kafka_offset)
            )''')
            cursor.execute('''CREATE INDEX IF NOT EXISTS canonical_booking_event_versions_event_visible_idx
                              ON canonical_booking_event_versions
                              (event_id, visible_at DESC, partition_id DESC, kafka_offset DESC)''')
            cursor.execute('''CREATE INDEX IF NOT EXISTS canonical_booking_event_versions_booking_event_idx
                              ON canonical_booking_event_versions
                              (booking_id, event_id, visible_at DESC)''')
            cursor.execute('''CREATE TABLE IF NOT EXISTS booking_feature_history_migrations (
                migration_name text PRIMARY KEY, completed_at timestamptz NOT NULL DEFAULT now()
            )''')
            # Serialize first-time backfill against other consumer startups. The
            # migration timestamp is the boundary after which accepted CDC
            # versions are complete; the initial canonical snapshot is visible
            # exactly at that boundary.
            cursor.execute('LOCK TABLE booking_feature_history_migrations IN EXCLUSIVE MODE')
            cursor.execute('''INSERT INTO booking_feature_history_migrations(migration_name)
                              VALUES ('backfill_current_canonical_v1') ON CONFLICT DO NOTHING''')
            if cursor.rowcount == 1:
                cursor.execute('''UPDATE booking_feature_history_migrations
                                     SET completed_at=clock_timestamp()
                                   WHERE migration_name='backfill_current_canonical_v1' ''')
                cursor.execute('''INSERT INTO canonical_booking_event_versions
                             (topic, partition_id, kafka_offset, event_id, booking_id, event_type,
                              amount_cents, currency_code, event_time, is_deleted, visible_at)
                           SELECT '__dataforge_canonical_backfill__', c.source_partition,
                                  c.source_offset, c.event_id, c.booking_id, c.event_type,
                                  c.amount_cents, c.currency_code, c.event_time, c.is_deleted,
                                  m.completed_at
                             FROM canonical_booking_events c
                             CROSS JOIN booking_feature_history_migrations m
                            WHERE m.migration_name='backfill_current_canonical_v1'
                              AND NOT EXISTS (
                              SELECT 1 FROM canonical_booking_event_versions v
                               WHERE v.event_id=c.event_id)
                           ON CONFLICT (topic, partition_id, kafka_offset) DO NOTHING''')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--max-records', type=int, default=0)
    parser.add_argument('--crash-after-sink', action='store_true', help='simulate crash after DB commit and before Kafka offset commit')
    parser.add_argument('--idle-timeout', type=float, default=0)
    args = parser.parse_args()
    sink_url = os.environ.get('DATAFORGE_CDC_SINK_URL', 'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge_warehouse')
    topic_prefix = os.environ.get('DATAFORGE_CDC_TOPIC_PREFIX', 'dataforge')
    consumer = KafkaConsumer(
        f'{topic_prefix}.public.booking_events',
        bootstrap_servers=os.environ.get('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:29092'),
        group_id='dataforge-canonical-sink-v1',
        enable_auto_commit=False,
        auto_offset_reset='earliest',
        session_timeout_ms=10000,
        heartbeat_interval_ms=3000,
        request_timeout_ms=10000,
        key_deserializer=DeserializeWrapper(_deserialize_json),
        value_deserializer=DeserializeWrapper(_deserialize_json),
        max_poll_records=1,
    )
    processed = 0
    last_message = time.monotonic()
    connection = None
    try:
        connection = psycopg2.connect(sink_url)
        ensure_quarantine_schema(connection)
        while True:
            batches = consumer.poll(timeout_ms=1000, max_records=1)
            messages = [message for records in batches.values() for message in records]
            if not messages:
                if args.idle_timeout and time.monotonic() - last_message >= args.idle_timeout:
                    break
                continue
            for record in messages:
                def crash_after_sink():
                    print(f'INJECTED_CRASH after durable sink at {record.topic}:{record.partition}:{record.offset}', flush=True)
                    os._exit(97)

                persist_and_commit(connection, consumer, record,
                                   after_persist=crash_after_sink if args.crash_after_sink else None)
                last_message = time.monotonic()
                processed += 1
                print(json.dumps({'topic': record.topic, 'partition': record.partition, 'offset': record.offset, 'operation': record.value.get('op') if record.value else 'tombstone', 'records_processed': processed}))
                if args.max_records and processed >= args.max_records:
                    return
    finally:
        try:
            if connection is not None:
                connection.close()
        finally:
            consumer.close()


if __name__ == '__main__':
    main()
