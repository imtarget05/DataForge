"""Run with python -m scripts.e2e_gold_fastapi against the local sandbox."""
import os
import secrets
import subprocess
import uuid
import tempfile
import sqlite3

import psycopg2
from fastapi.testclient import TestClient


def setting(key):
    return subprocess.check_output(
        ['docker', 'exec', 'dataforge-postgres-1', 'printenv', key], text=True
    ).strip()


def main(tmp):
    dsn = psycopg2.extensions.make_dsn(
        host='127.0.0.1', port=55433, user=setting('POSTGRES_USER'),
        password=setting('POSTGRES_PASSWORD'), dbname=setting('POSTGRES_DB'))
    schema = 'gold_test_' + uuid.uuid4().hex
    token = secrets.token_hex(32)
    os.environ.update(DATAFORGE_MONITORING_DB=tmp+"/audit.db", DATAFORGE_ANALYTICS_TENANT="fixture", DATAFORGE_DATABASE_URL=psycopg2.extensions.make_dsn(
        dsn, options='-csearch_path=' + schema), DATAFORGE_ANALYTICS_TOKEN=token)
    from analytics_api import app
    db = psycopg2.connect(dsn)
    try:
        with db, db.cursor() as cur:
            cur.execute('CREATE SCHEMA ' + schema)
            cur.execute('SET search_path TO ' + schema)
            cur.execute('CREATE TABLE gold_daily_revenue AS SELECT * FROM public.gold_daily_revenue WITH NO DATA')
            cur.execute("""INSERT INTO gold_daily_revenue
                (event_date,currency_code,revenue_cents,paid_bookings,cancelled_bookings,source_events,updated_at)
                SELECT date '2026-01-01'+i,'USD',100+i,1,0,1,now()
                FROM generate_series(0,4) AS i""")
        with TestClient(app, headers={'Authorization': 'Bearer '+token}) as client:
            params = {'limit': 2}
            amounts = []
            for count in (2, 2, 1):
                result = client.get('/v1/analytics/revenue', params=params)
                result.raise_for_status()
                page = result.json()
                assert len(page['rows']) == count
                amounts.extend(int(row['revenue_cents']) for row in page['rows'])
                params['cursor'] = page['page']['next_cursor']
            assert not params['cursor'] and amounts == list(range(100, 105))
            print('PASS: PostgreSQL Gold pages 2/2/1, exact totals and terminal cursor')
            path = '/v1/analytics/revenue'
            denied = client.get(path+'?tenant=other')
            assert denied.status_code == 403
            os.environ['DATAFORGE_ANALYTICS_QUERY_TIMEOUT_MS'] = '150'
            with db, db.cursor() as cur:
                cur.execute('LOCK TABLE gold_daily_revenue IN ACCESS EXCLUSIVE MODE')
                timeout = client.get(path)
                assert timeout.status_code == 503, timeout.status_code
            restored = client.get(path+'?tenant=fixture')
            assert restored.status_code == 200
            with sqlite3.connect(tmp+'/audit.db') as audit:
                for response in [denied, timeout, restored]:
                    row = audit.execute('SELECT tenant,status FROM analytics_outcomes WHERE request_id=?',
                                        (response.headers['x-request-id'],)).fetchone()
                    assert row == ('fixture', response.status_code)
            print('PASS: tenant denial, locked table timeout, recovery and persisted outcomes')
    finally:
        with db, db.cursor() as cur:
            cur.execute('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE')
        db.close()


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as tmp:
        main(tmp)
