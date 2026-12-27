"""Emit retryable, payload-free alerts for new CDC schema quarantines."""
import hashlib
import json
import os
import sys
from contextlib import closing

import psycopg2

SCHEMA_REASONS = (
    'additional_properties_not_allowed',
    'schema_version_field_mismatch',
    'schema_version_required_for_v2',
    'unsupported_schema_version',
)


def emit_pending(dsn, output=print):
    with closing(psycopg2.connect(dsn)) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute('''CREATE TABLE IF NOT EXISTS cdc_schema_alert_deliveries (
                topic text NOT NULL, partition_id integer NOT NULL,
                kafka_offset bigint NOT NULL, reason text NOT NULL,
                emitted_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (topic, partition_id, kafka_offset, reason)
            )''')
            cursor.execute('''SELECT q.topic,q.partition_id,q.kafka_offset,q.reason
                FROM cdc_quarantine_events AS q
                LEFT JOIN cdc_schema_alert_deliveries AS d
                  ON d.topic=q.topic AND d.partition_id=q.partition_id
                 AND d.kafka_offset=q.kafka_offset AND d.reason=q.reason
                WHERE q.reason = ANY(%s) AND d.topic IS NULL
                ORDER BY q.quarantined_at,q.topic,q.partition_id,q.kafka_offset''',
                (list(SCHEMA_REASONS),))
            pending = cursor.fetchall()
        emitted = 0
        for topic, partition, offset, reason in pending:
            identity = f'{topic}:{partition}:{offset}:{reason}'
            event = {
                'alert': 'cdc_schema_incompatible',
                'alert_id': hashlib.sha256(identity.encode()).hexdigest(),
                'topic': topic, 'partition': partition, 'offset': offset,
                'reason': reason,
            }
            # Log before acknowledging. A crash can repeat this alert, but
            # cannot silently lose it; receivers deduplicate by alert_id.
            output(json.dumps(event, ensure_ascii=False), flush=True)
            with connection, connection.cursor() as cursor:
                cursor.execute('''INSERT INTO cdc_schema_alert_deliveries
                    (topic,partition_id,kafka_offset,reason) VALUES (%s,%s,%s,%s)
                    ON CONFLICT DO NOTHING''', (topic, partition, offset, reason))
            emitted += 1
    return emitted


def main():
    dsn = os.getenv('DATAFORGE_DATABASE_URL')
    if not dsn:
        raise SystemExit('Set DATAFORGE_DATABASE_URL to the warehouse database')
    return 2 if emit_pending(dsn) else 0


if __name__ == '__main__':
    sys.exit(main())
