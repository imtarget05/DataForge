"""Measure one 20-event CDC burst from source commit through the Gold mart."""
from __future__ import annotations

import json
import os
import platform
import resource
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
SOURCE_URL = os.getenv('DATAFORGE_CDC_SOURCE_URL', 'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge')
SINK_URL = os.getenv('DATAFORGE_DATABASE_URL', 'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge_warehouse')


def run_consumer(count: int) -> None:
    result = subprocess.run([sys.executable, str(ROOT / 'scripts/cdc_consumer.py'), '--max-records', str(count)],
                            cwd=ROOT, capture_output=True, text=True, timeout=90)
    if result.returncode:
        raise RuntimeError(f'CDC consumer failed: {result.stderr[-1500:]}')


def drain_consumer() -> None:
    result = subprocess.run([sys.executable, str(ROOT / 'scripts/cdc_consumer.py'), '--idle-timeout', '2'],
                            cwd=ROOT, capture_output=True, text=True, timeout=120)
    if result.returncode:
        raise RuntimeError(f'CDC consumer drain failed: {result.stderr[-1500:]}')


def run_mart() -> None:
    executable = os.getenv('DATAFORGE_MAGE_BIN', str(ROOT / '.venv/bin/mage'))
    existing_pythonpath = os.environ.get('PYTHONPATH')
    pythonpath = str(ROOT) if not existing_pythonpath else str(ROOT) + os.pathsep + existing_pythonpath
    result = subprocess.run([executable, 'run', '.', 'cdc_revenue_mart', '--test'], cwd=ROOT,
                            env={**os.environ, 'DATAFORGE_DATABASE_URL': SINK_URL,
                                 'PYTHONPATH': pythonpath},
                            capture_output=True, text=True, timeout=180)
    if result.returncode:
        raise RuntimeError(f'CDC Gold mart failed: {result.stderr[-1500:]}')


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, max(0, int((len(ordered) - 1) * fraction + 0.999999)))], 3)


def child_resources() -> tuple[float, float, int]:
    """CPU time and largest child RSS; excludes PostgreSQL/Kafka containers."""
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    rss = usage.ru_maxrss if platform.system() == 'Darwin' else usage.ru_maxrss * 1024
    return usage.ru_utime, usage.ru_stime, int(rss)


def main() -> int:
    count = int(os.getenv('DATAFORGE_LATENCY_EVENT_COUNT', '20'))
    rounds = int(os.getenv('DATAFORGE_LATENCY_ROUNDS', '5'))
    if count < 10 or count > 100:
        raise SystemExit('DATAFORGE_LATENCY_EVENT_COUNT must be between 10 and 100')
    if rounds < 3 or rounds > 20:
        raise SystemExit('DATAFORGE_LATENCY_ROUNDS must be between 3 and 20')
    batch_id = uuid4().hex
    events = []
    batch_latencies = []
    validations = []
    try:
        # Debezium emits a second Kafka tombstone record after each delete.
        # Drain any previous E2E cleanup backlog before starting the timed window.
        drain_consumer()
        cpu_before = child_resources()
        all_valid = True
        for round_number in range(rounds):
            batch = [(f'latency-{batch_id}-{round_number:02d}-{i:03d}',
                      f'trip-latency-{batch_id}-{round_number:02d}-{i:03d}') for i in range(count)]
            events.extend(batch)
            with psycopg2.connect(SOURCE_URL) as source, source.cursor() as cursor:
                now = datetime.now(timezone.utc)
                cursor.executemany('''INSERT INTO booking_events
                    (event_id,booking_id,event_type,amount_cents,event_time)
                    VALUES (%s,%s,'paid',1000,%s)''',
                    [(event_id, booking_id, now) for event_id, booking_id in batch])
            committed = time.perf_counter()
            run_consumer(count)
            with psycopg2.connect(SINK_URL) as sink, sink.cursor() as cursor:
                cursor.execute('SELECT count(*) FROM canonical_booking_events WHERE event_id = ANY(%s)',
                               ([event_id for event_id, _ in batch],))
                canonical_events = cursor.fetchone()[0]
            run_mart()
            ready = time.perf_counter()
            with psycopg2.connect(SINK_URL) as sink, sink.cursor() as cursor:
                cursor.execute('''SELECT count(DISTINCT booking_id), min(date_key)
                    FROM cdc_fact_booking_state WHERE booking_id = ANY(%s)''',
                               ([booking_id for _, booking_id in batch],))
                observed_bookings, event_date = cursor.fetchone()
                cursor.execute('''SELECT count(*) FROM cdc_fact_booking_state
                    WHERE booking_id = ANY(%s) AND booking_status='paid' AND amount_cents=1000''',
                               ([booking_id for _, booking_id in batch],))
                matched_facts = cursor.fetchone()[0]
                cursor.execute('''SELECT paid_bookings FROM cdc_gold_daily_revenue
                    WHERE event_date=%s AND currency_code='USD' ''', (event_date,))
                gold = cursor.fetchone()
            all_valid = all_valid and observed_bookings == count and matched_facts == count and gold and gold[0] >= count
            batch_latencies.append(round((ready - committed) * 1000, 3))
            validations.append({'round': round_number + 1, 'expected_facts': count,
                                'canonical_events': canonical_events,
                                'observed_unique_facts': observed_bookings, 'matched_facts': matched_facts,
                                'gold_paid_bookings': gold[0] if gold else None})
        cpu_after = child_resources()
        result = {'result': 'PASS' if all_valid else 'FAIL',
                  'workload': f'{rounds} sequential single-transaction bursts, {count} CDC events each, one complete Gold rebuild per burst',
                  'rounds': rounds, 'events_per_round': count, 'total_source_events': len(events),
                  'batch_commit_to_gold_ready_ms': batch_latencies,
                  'round_p50_ms': percentile(batch_latencies, .50),
                  'round_p95_ms': percentile(batch_latencies, .95),
                  'round_p99_ms': percentile(batch_latencies, .99),
                  'consumer_and_mage_child_user_cpu_s': round(cpu_after[0] - cpu_before[0], 3),
                  'consumer_and_mage_child_system_cpu_s': round(cpu_after[1] - cpu_before[1], 3),
                  'largest_consumer_or_mage_child_rss_bytes': cpu_after[2],
                  'resource_scope': 'child processes only; excludes PostgreSQL, Kafka, Debezium and cleanup',
                  'round_validations': validations,
                  'all_rounds_reconciled_to_gold': bool(all_valid)}
        print(json.dumps(result))
        return 0 if all_valid else 1
    finally:
        # Remove only this run's source rows and propagate their tombstones through
        # the same sink and mart so the benchmark leaves no booking facts behind.
        with psycopg2.connect(SOURCE_URL) as source, source.cursor() as cursor:
            cursor.execute('DELETE FROM booking_events WHERE event_id = ANY(%s)',
                           ([event_id for event_id, _ in events],))
            deleted = cursor.rowcount
        if deleted:
            drain_consumer()
            run_mart()


if __name__ == '__main__':
    raise SystemExit(main())
