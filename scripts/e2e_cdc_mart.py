"""Verify live canonical CDC state reconciles into its separate Gold mart."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import psycopg2

ROOT = Path(__file__).resolve().parents[1]


def mart_snapshot(cursor) -> dict[str, tuple[int, str]]:
    """Return deterministic, payload-free fingerprints of CDC facts and Gold."""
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


def run_pipeline() -> None:
    executable = os.getenv('DATAFORGE_MAGE_BIN', 'mage')
    result = subprocess.run([executable, 'run', '.', 'cdc_revenue_mart', '--test'], cwd=ROOT,
                            env=os.environ.copy(), capture_output=True, text=True, timeout=300)
    if result.returncode:
        raise RuntimeError(f'CDC mart pipeline failed: {result.stderr[-2000:]}')


def main() -> int:
    url = os.getenv('DATAFORGE_DATABASE_URL')
    if not url:
        raise SystemExit('Set DATAFORGE_DATABASE_URL')
    run_pipeline()
    with psycopg2.connect(url) as connection, connection.cursor() as cursor:
        cursor.execute('''WITH ranked AS (
                SELECT booking_id,event_type,amount_cents,currency_code,event_time,is_deleted,
                    row_number() OVER (PARTITION BY booking_id ORDER BY event_time DESC,updated_at DESC,source_partition DESC,source_offset DESC,event_id DESC) AS current_rank,
                    count(*) OVER (PARTITION BY booking_id) AS source_events
                  FROM canonical_booking_events WHERE booking_id IS NOT NULL AND btrim(booking_id)<>''
            ), current_state AS (
                SELECT booking_id,(event_time AT TIME ZONE 'UTC')::date AS date_key,event_type AS booking_status,amount_cents,currency_code,source_events
                  FROM ranked WHERE current_rank=1 AND NOT is_deleted
            )
            SELECT count(*),count(DISTINCT booking_id),
                   sum(CASE WHEN booking_status='paid' THEN amount_cents ELSE 0 END),
                   sum((booking_status='paid')::int),sum((booking_status='cancelled')::int),sum(source_events)
              FROM current_state''')
        expected_facts = cursor.fetchone()
        cursor.execute('''SELECT count(*),count(DISTINCT booking_id),
                   sum(CASE WHEN booking_status='paid' THEN amount_cents ELSE 0 END),
                   sum((booking_status='paid')::int),sum((booking_status='cancelled')::int),sum(source_events)
              FROM cdc_fact_booking_state''')
        observed_facts = cursor.fetchone()
        cursor.execute('''WITH ranked AS (
                SELECT booking_id,event_type,amount_cents,currency_code,event_time,is_deleted,
                    row_number() OVER (PARTITION BY booking_id ORDER BY event_time DESC,updated_at DESC,source_partition DESC,source_offset DESC,event_id DESC) AS current_rank,
                    count(*) OVER (PARTITION BY booking_id) AS source_events
                  FROM canonical_booking_events WHERE booking_id IS NOT NULL AND btrim(booking_id)<>''
            ), current_state AS (
                SELECT booking_id,(event_time AT TIME ZONE 'UTC')::date AS event_date,event_type AS booking_status,amount_cents,currency_code,source_events
                  FROM ranked WHERE current_rank=1 AND NOT is_deleted
            ), expected AS (
                SELECT event_date,currency_code,
                    sum(CASE WHEN booking_status='paid' THEN amount_cents ELSE 0 END) AS revenue_cents,
                    sum((booking_status='paid')::int) AS paid_bookings,
                    sum((booking_status='cancelled')::int) AS cancelled_bookings,sum(source_events) AS source_events
                  FROM current_state GROUP BY event_date,currency_code
            )
            SELECT count(*) FROM expected e FULL JOIN cdc_gold_daily_revenue g USING(event_date,currency_code)
             WHERE e.event_date IS NULL OR g.event_date IS NULL OR e.revenue_cents IS DISTINCT FROM g.revenue_cents
                OR e.paid_bookings IS DISTINCT FROM g.paid_bookings OR e.cancelled_bookings IS DISTINCT FROM g.cancelled_bookings
                OR e.source_events IS DISTINCT FROM g.source_events''')
        gold_differences = cursor.fetchone()[0]
        cursor.execute('''SELECT count(*) FROM cdc_fact_booking_state f LEFT JOIN dim_date d ON d.date_key=f.date_key WHERE d.date_key IS NULL''')
        orphan_dates = cursor.fetchone()[0]
        cursor.execute('SELECT count(*) FROM cdc_gold_daily_revenue')
        gold_rows = cursor.fetchone()[0]
        first_snapshot = mart_snapshot(cursor)
    first_run_facts, first_run_gold = observed_facts[0], gold_rows
    run_pipeline()
    with psycopg2.connect(url) as connection, connection.cursor() as cursor:
        replay_snapshot = mart_snapshot(cursor)
    replay_facts = replay_snapshot['facts'][0]
    replay_gold = replay_snapshot['gold'][0]
    fact_snapshot_stable = first_snapshot['facts'] == replay_snapshot['facts']
    gold_snapshot_stable = first_snapshot['gold'] == replay_snapshot['gold']
    result = {'result': 'PASS', 'expected_canonical_facts': expected_facts[0], 'observed_cdc_facts': observed_facts[0],
              'expected_unique_bookings': expected_facts[1], 'observed_unique_bookings': observed_facts[1],
              'fact_totals_expected': expected_facts[2:], 'fact_totals_observed': observed_facts[2:],
              'gold_reconciliation_differences': gold_differences, 'orphan_date_keys': orphan_dates,
              'gold_daily_rows': gold_rows, 'fact_rows_after_replay': replay_facts,
              'gold_rows_after_replay': replay_gold,
              'fact_snapshot_stable': fact_snapshot_stable,
              'gold_snapshot_stable': gold_snapshot_stable}
    if (expected_facts != observed_facts or gold_differences or orphan_dates
            or first_run_facts != replay_facts or first_run_gold != replay_gold
            or not fact_snapshot_stable or not gold_snapshot_stable):
        result['result'] = 'FAIL'
        print(json.dumps(result, default=str))
        return 1
    print(json.dumps(result, default=str))
    return 0


if __name__ == '__main__':
    sys.exit(main())
