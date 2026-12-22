"""Replay a bounded synthetic CDC window and fingerprint facts plus Gold."""
from __future__ import annotations

import io
import json
import os
import sys
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from analytics_server import DATABASE_URL, application


def request(token: str, key: str, payload: dict) -> tuple[int, dict]:
    raw = json.dumps(payload).encode()
    environ = {
        'REQUEST_METHOD': 'POST', 'PATH_INFO': '/v1/replays', 'QUERY_STRING': '',
        'CONTENT_LENGTH': str(len(raw)), 'CONTENT_TYPE': 'application/json',
        'wsgi.input': io.BytesIO(raw), 'HTTP_AUTHORIZATION': f'Bearer {token}',
        'HTTP_IDEMPOTENCY_KEY': key,
    }
    result = {}
    body = b''.join(application(
        environ, lambda status, _headers: result.update(status=int(status.split()[0]))))
    return result['status'], json.loads(body)


def validated_synthetic_database_url(environ: dict[str, str]) -> str:
    """Require replay target to be designated synthetic and isolated from source."""
    url = environ.get('DATAFORGE_DATABASE_URL', '')
    synthetic_url = environ.get('DATAFORGE_E2E_SYNTHETIC_DATABASE_URL', '')
    source_url = environ.get('DATAFORGE_SOURCE_DATABASE_URL', '')
    if not url or not synthetic_url or url != synthetic_url:
        raise SystemExit('Set DATAFORGE_DATABASE_URL to the explicitly designated synthetic E2E database')
    if not source_url or url == source_url:
        raise SystemExit('Set a separate DATAFORGE_SOURCE_DATABASE_URL for CDC replay E2E')
    if not DATABASE_URL or DATABASE_URL != url:
        raise SystemExit('Analytics API DATABASE_URL must match the synthetic E2E database')
    return url


def snapshot(url: str) -> dict[str, tuple[int, str]]:
    """Return payload-free fingerprints of CDC facts and Gold."""
    with psycopg2.connect(url) as connection, connection.cursor() as cursor:
        cursor.execute('''SELECT count(*), md5(COALESCE(string_agg(
                to_jsonb(snapshot_row)::text, E'\\n' ORDER BY snapshot_row.booking_id), ''))
            FROM (SELECT booking_id,date_key,booking_status,amount_cents,currency_code,source_events
                    FROM cdc_fact_booking_state) AS snapshot_row''')
        facts = cursor.fetchone()
        cursor.execute('''SELECT count(*), md5(COALESCE(string_agg(
                to_jsonb(snapshot_row)::text, E'\\n'
                ORDER BY snapshot_row.event_date,snapshot_row.currency_code), ''))
            FROM (SELECT event_date,currency_code,revenue_cents,paid_bookings,
                         cancelled_bookings,source_events
                    FROM cdc_gold_daily_revenue) AS snapshot_row''')
        gold = cursor.fetchone()
    return {'facts': facts, 'gold': gold}


def main() -> int:
    url = validated_synthetic_database_url(os.environ)
    token = os.environ.get('DATAFORGE_ANALYTICS_TOKEN', '')
    if not token or not os.environ.get('DATAFORGE_MAGE_BIN'):
        raise SystemExit('Set DATAFORGE_ANALYTICS_TOKEN and DATAFORGE_MAGE_BIN')
    with psycopg2.connect(url) as connection, connection.cursor() as cursor:
        cursor.execute('''SELECT min((event_time AT TIME ZONE 'UTC')::date),
                                 max((event_time AT TIME ZONE 'UTC')::date)
                            FROM canonical_booking_events''')
        start, end = cursor.fetchone()
    if not start or not end:
        raise SystemExit('Canonical CDC fixture is empty')
    window_start = max(start, end - timedelta(days=365))
    payload = {'pipeline_name': 'cdc_revenue_mart', 'replay_window': {
        'start_date': window_start.isoformat(), 'end_date': end.isoformat()}}
    unauthenticated, _ = request('', 'unauth-' + uuid4().hex, payload)
    first_key, second_key = 'cdc-replay-' + uuid4().hex, 'cdc-replay-' + uuid4().hex
    first_status, first = request(token, first_key, payload)
    snapshot_first = snapshot(url)
    second_status, _ = request(token, second_key, payload)
    snapshot_second = snapshot(url)
    replay_status, replay = request(token, first_key, payload)
    result = {
        'result': 'PASS', 'unauthenticated_status': unauthenticated,
        'first_status': first_status, 'second_status': second_status,
        'same_window_replay_stable': snapshot_first == snapshot_second,
        'same_key_replay_status': replay_status,
        'same_key_replay_run': first.get('run_id') == replay.get('run_id'),
        'first_mart_snapshot': snapshot_first, 'second_mart_snapshot': snapshot_second,
        'window': payload['replay_window'],
    }
    if not (unauthenticated == 401 and first_status == 201 and second_status == 201 and
            snapshot_first == snapshot_second and replay_status == 200 and
            result['same_key_replay_run']):
        result['result'] = 'FAIL'
    print(json.dumps(result, default=str))
    return 0 if result['result'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
