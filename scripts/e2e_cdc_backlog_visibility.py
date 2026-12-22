"""Verify authenticated freshness exposes a real CDC backlog and its drain."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
SOURCE_URL = os.getenv('DATAFORGE_CDC_SOURCE_URL', 'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge')
API_URL = os.getenv('DATAFORGE_ANALYTICS_URL', 'http://127.0.0.1:6790')
TOKEN = os.getenv('DATAFORGE_ANALYTICS_TOKEN', '')


def freshness() -> dict:
    request = Request(f'{API_URL}/v1/analytics/revenue', headers={'Authorization': f'Bearer {TOKEN}'})
    with urlopen(request, timeout=10) as response:
        return json.loads(response.read())['freshness']['cdc']


def consume_one() -> None:
    result = subprocess.run([sys.executable, str(ROOT / 'scripts/cdc_consumer.py'), '--max-records', '1'],
                            cwd=ROOT, capture_output=True, text=True, timeout=90)
    if result.returncode:
        raise RuntimeError(f'CDC consumer failed: {result.stderr[-1200:]}')


def drain_consumer() -> None:
    result = subprocess.run([sys.executable, str(ROOT / 'scripts/cdc_consumer.py'), '--idle-timeout', '2'],
                            cwd=ROOT, capture_output=True, text=True, timeout=120)
    if result.returncode:
        raise RuntimeError(f'CDC drain failed: {result.stderr[-1200:]}')


def rebuild_mart() -> None:
    executable = os.getenv('DATAFORGE_MAGE_BIN', str(ROOT / '.venv/bin/mage'))
    result = subprocess.run([executable, 'run', '.', 'cdc_revenue_mart', '--test'], cwd=ROOT,
                            env=os.environ.copy(), capture_output=True, text=True, timeout=180)
    if result.returncode:
        raise RuntimeError(f'CDC mart failed: {result.stderr[-1200:]}')


def main() -> int:
    if not TOKEN:
        raise SystemExit('Set DATAFORGE_ANALYTICS_TOKEN')
    event_id = 'lag-e2e-' + uuid4().hex
    booking_id = 'trip-' + event_id
    baseline = freshness()
    if baseline.get('state') != 'available' or baseline.get('backlog_records') != 0:
        raise SystemExit(f'Expected caught-up baseline, got {baseline}')
    inserted = False
    try:
        with psycopg2.connect(SOURCE_URL) as source, source.cursor() as cursor:
            cursor.execute('''INSERT INTO booking_events(event_id,booking_id,event_type,amount_cents,event_time)
                VALUES (%s,%s,'paid',1, now())''', (event_id, booking_id))
        inserted = True
        deadline = time.monotonic() + 30
        pending = freshness()
        while pending.get('backlog_records', 0) == 0 and time.monotonic() < deadline:
            time.sleep(.2)
            pending = freshness()
        if pending.get('state') != 'available' or pending.get('backlog_records', 0) < 1:
            raise AssertionError(f'New source event did not appear in Kafka backlog: {pending}')
        consume_one()
        rebuild_mart()
        drained = freshness()
        result = {'result': 'PASS' if drained.get('state') == 'available' and drained.get('backlog_records') == 0 else 'FAIL',
                  'baseline_backlog': baseline.get('backlog_records'),
                  'pending_backlog': pending.get('backlog_records'),
                  'drained_backlog': drained.get('backlog_records'),
                  'topic': pending.get('topic'), 'group': pending.get('consumer_group')}
        print(json.dumps(result))
        return 0 if result['result'] == 'PASS' else 1
    finally:
        if inserted:
            with psycopg2.connect(SOURCE_URL) as source, source.cursor() as cursor:
                cursor.execute('DELETE FROM booking_events WHERE event_id=%s', (event_id,))
            drain_consumer()
            rebuild_mart()


if __name__ == '__main__':
    raise SystemExit(main())
