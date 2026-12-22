"""Live PostgreSQL E2E for the authenticated booking feature store."""
from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from wsgiref.simple_server import make_server, WSGIServer
from socketserver import ThreadingMixIn

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault('DATAFORGE_DATABASE_URL', 'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge_warehouse')
os.environ.setdefault('DATAFORGE_ANALYTICS_TOKEN', 'dataforge-feature-e2e-token')
sys.path.insert(0, str(ROOT))
from analytics_server import application
from booking_feature_dataset import FEATURE_COLUMNS, load_feature_dataset


class ThreadingWSGIServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True


def get(base: str, booking: str, token: str | None, as_of: datetime | None = None):
    headers = {'Authorization': f'Bearer {token}'} if token else {}
    query = f'booking_id={booking}'
    if as_of is not None:
        from urllib.parse import quote
        query += f'&as_of={quote(as_of.isoformat())}'
    try:
        with urlopen(Request(f'{base}/v1/features/booking?{query}', headers=headers), timeout=10) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def main() -> int:
    token = os.environ['DATAFORGE_ANALYTICS_TOKEN']
    database_url = os.environ['DATAFORGE_DATABASE_URL']
    booking = f'feature-parity-{uuid.uuid4().hex}'
    event_ids = [f'{booking}-{index}' for index in range(4)]
    with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute('''SELECT completed_at FROM booking_feature_history_migrations
                           WHERE migration_name='backfill_current_canonical_v1' ''')
        history_started_at = cursor.fetchone()[0]
    cutoff = max(datetime.now(timezone.utc).replace(microsecond=0),
                 history_started_at + timedelta(minutes=1))
    events = [
        (event_ids[0], booking, 'paid', 500, 'USD', cutoff - timedelta(days=1), False, 800001, 1),
        (event_ids[1], booking, 'cancelled', 0, 'USD', cutoff - timedelta(hours=12), False, 800001, 2),
        (event_ids[2], booking, 'paid', 300, 'USD', cutoff - timedelta(hours=6), True, 800001, 3),
        (event_ids[3], booking, 'paid', 900, 'USD', cutoff + timedelta(days=1), False, 800001, 4),
    ]
    connection = psycopg2.connect(database_url)
    try:
        with connection, connection.cursor() as cursor:
            cursor.executemany('''INSERT INTO canonical_booking_events
                (event_id,booking_id,event_type,amount_cents,currency_code,event_time,is_deleted,source_partition,source_offset)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)''', events)
            cursor.executemany('''INSERT INTO canonical_booking_event_versions
                (topic,partition_id,kafka_offset,event_id,booking_id,event_type,amount_cents,
                 currency_code,event_time,is_deleted,visible_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''', [
                ('synthetic.feature.store', event[7], event[8], event[0], event[1], event[2],
                 event[3], event[4], event[5], event[6], cutoff - timedelta(seconds=1))
                for event in events])
        with make_server('127.0.0.1', 0, application, server_class=ThreadingWSGIServer) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f'http://127.0.0.1:{server.server_port}'
                denied, _ = get(base, booking, None)
                point_status, point_payload = get(base, booking, token, cutoff)
                current_status, current_payload = get(base, booking, token, cutoff + timedelta(days=2))
                missing, _ = get(base, 'missing-booking', token)
                offline_point_rows = load_feature_dataset(database_url, cutoff)
                offline_current_rows = load_feature_dataset(database_url, cutoff + timedelta(days=2))
            finally:
                server.shutdown()
                thread.join(timeout=2)
    finally:
        with connection, connection.cursor() as cursor:
            cursor.execute('DELETE FROM canonical_booking_events WHERE event_id = ANY(%s)', (event_ids,))
            cursor.execute('DELETE FROM canonical_booking_event_versions WHERE topic=%s AND event_id = ANY(%s)',
                           ('synthetic.feature.store', event_ids))
        connection.close()
    point_features = point_payload.get('features', {})
    current_features = current_payload.get('features', {})
    offline_point = next((row for row in offline_point_rows if row['booking_id'] == booking), {})
    offline_current = next((row for row in offline_current_rows if row['booking_id'] == booking), {})
    expected_point = {'paid_event_count': 1, 'cancelled_event_count': 1, 'paid_amount_cents': 500,
                      'currency_code': 'USD', 'multiple_currencies': False}
    expected_current = {'paid_event_count': 2, 'cancelled_event_count': 1, 'paid_amount_cents': 1400,
                        'currency_code': 'USD', 'multiple_currencies': False}
    point_parity = all(point_features.get(key) == offline_point.get(key) == value
                       for key, value in expected_point.items()) and offline_point.get('feature_version') == 'booking-history-v1'
    current_parity = all(current_features.get(key) == offline_current.get(key) == value
                         for key, value in expected_current.items()) and offline_current.get('feature_version') == 'booking-history-v1'
    point_parity = point_parity and all(point_features.get(key) == offline_point.get(key) for key in FEATURE_COLUMNS)
    current_parity = current_parity and all(current_features.get(key) == offline_current.get(key) for key in FEATURE_COLUMNS)
    passed = (denied == 401 and point_status == 200 and current_status == 200 and missing == 404 and
              point_payload.get('booking_id') == booking and current_payload.get('booking_id') == booking and
              point_payload.get('feature_version') == 'booking-history-v1' and current_payload.get('feature_version') == 'booking-history-v1' and
              point_parity and current_parity)
    print(json.dumps({'result': 'PASS' if passed else 'FAIL', 'unauthenticated_status': denied,
                      'point_in_time_status': point_status, 'current_snapshot_status': current_status,
                      'unknown_booking_status': missing, 'feature_version': point_payload.get('feature_version'),
                      'offline_point_in_time_parity': point_parity, 'offline_current_snapshot_parity': current_parity,
                      'offline_dataset_rows': len(offline_current_rows),
                      'point_in_time_features': point_features, 'current_snapshot_features': current_features,
                      'future_event_excluded': point_features.get('paid_amount_cents') == 500,
                      'tombstone_excluded': point_features.get('paid_event_count') == 1}))
    return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
