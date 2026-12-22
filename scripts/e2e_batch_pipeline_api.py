"""Exercise authenticated, idempotent batch runs through the DataForge API."""
from __future__ import annotations

import io
import json
import os
import sys
from pathlib import Path
from uuid import uuid4

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault('DATAFORGE_ANALYTICS_TOKEN', 'local-e2e-batch-token')
from analytics_server import application  # noqa: E402


def request(token: str | None, key: str | None, payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    environ = {
        'REQUEST_METHOD': 'POST', 'PATH_INFO': '/v1/pipeline-runs', 'QUERY_STRING': '',
        'CONTENT_LENGTH': str(len(body)), 'CONTENT_TYPE': 'application/json',
        'wsgi.input': io.BytesIO(body),
    }
    if token:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    if key:
        environ['HTTP_IDEMPOTENCY_KEY'] = key
    response = {}
    result = b''.join(application(environ, lambda status, _headers: response.update(status=int(status.split()[0]))))
    return response['status'], json.loads(result)


def main() -> int:
    database_url = os.environ.get('DATAFORGE_DATABASE_URL')
    if not database_url:
        raise SystemExit('Set DATAFORGE_DATABASE_URL')
    token = os.environ['DATAFORGE_ANALYTICS_TOKEN']
    if not os.environ.get('DATAFORGE_MAGE_BIN'):
        raise SystemExit('Set DATAFORGE_MAGE_BIN to the pinned Mage executable')
    with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute('SELECT count(*) FROM booking_event_cdc')
        before = cursor.fetchone()[0]
    unauthenticated, _ = request(None, 'batch-unauthorized', {'pipeline_name': 'transport_revenue'})
    key = f'batch-e2e-{uuid4().hex}'
    first_status, first = request(token, key, {'pipeline_name': 'transport_revenue'})
    replay_status, replay = request(token, key, {'pipeline_name': 'transport_revenue'})
    rerun_key = f'batch-e2e-rerun-{uuid4().hex}'
    rerun_status, rerun = request(token, rerun_key, {'pipeline_name': 'transport_revenue'})
    with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute('SELECT count(*) FROM booking_event_cdc')
        after = cursor.fetchone()[0]
        cursor.execute('''SELECT count(*) FROM data_pipeline_runs WHERE idempotency_key IN (%s,%s)
                            AND status='succeeded' AND exit_code=0''', (key, rerun_key))
        successful_runs = cursor.fetchone()[0]
    result = {
        'result': 'PASS', 'unauthenticated_status': unauthenticated,
        'first_status': first_status, 'replay_status': replay_status,
        'replay_same_run': first.get('run_id') == replay.get('run_id'),
        'new_key_status': rerun_status, 'new_key_created_run': first.get('run_id') != rerun.get('run_id'),
        'business_event_rows_before': before, 'business_event_rows_after': after,
        'successful_durable_run_rows': successful_runs,
    }
    if not (unauthenticated == 401 and first_status == 201 and replay_status == 200
            and result['replay_same_run'] and rerun_status == 201 and result['new_key_created_run']
            and before == after and successful_runs == 2):
        result['result'] = 'FAIL'
        print(json.dumps(result))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
