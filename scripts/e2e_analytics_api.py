"""Verify BI API auth, date validation and agreement with the local Gold mart."""
import json
import os
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import psycopg2


def get(url: str, token: str | None = None):
    headers = {'Authorization': f'Bearer {token}'} if token else {}
    try:
        response = urlopen(Request(url, headers=headers), timeout=15)
        return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def get_text(url: str):
    try:
        response = urlopen(Request(url), timeout=15)
        return response.status, response.read().decode('utf-8')
    except HTTPError as error:
        return error.code, error.read().decode('utf-8', errors='replace')


def main() -> int:
    base = os.getenv('DATAFORGE_ANALYTICS_URL', 'http://127.0.0.1:6790')
    token, database_url = os.environ.get('DATAFORGE_ANALYTICS_TOKEN'), os.environ.get('DATAFORGE_DATABASE_URL')
    if not token or not database_url:
        raise SystemExit('Set DATAFORGE_ANALYTICS_TOKEN and DATAFORGE_DATABASE_URL')
    denied, _ = get(f'{base}/v1/analytics/revenue')
    status, payload = get(f'{base}/v1/analytics/revenue', token)
    invalid, _ = get(f'{base}/v1/analytics/revenue?start=2026-12-20&end=2026-12-19', token)
    invalid_currency, _ = get(f'{base}/v1/analytics/revenue?currency_code=ABC', token)
    eur_status, eur_payload = get(f'{base}/v1/analytics/revenue?currency_code=EUR', token)
    quality_denied, _ = get(f'{base}/v1/analytics/quality')
    quality_status, quality = get(f'{base}/v1/analytics/quality', token)
    dashboard_status, dashboard = get_text(f'{base}/')
    with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT event_date::text,currency_code,revenue_cents,paid_bookings,cancelled_bookings,source_events FROM gold_daily_revenue WHERE currency_code='USD' ORDER BY event_date")
        expected = cursor.fetchall()
        cursor.execute("SELECT event_date::text,currency_code,revenue_cents,paid_bookings,cancelled_bookings,source_events FROM gold_daily_revenue WHERE currency_code='EUR' ORDER BY event_date")
        expected_eur = cursor.fetchall()
        cursor.execute("SELECT to_regclass('public.booking_event_rejects') IS NOT NULL, to_regclass('public.cdc_quarantine_events') IS NOT NULL")
        batch_exists, cdc_exists = cursor.fetchone()
        batch_count = 0
        cdc_count = 0
        if batch_exists:
            cursor.execute('SELECT count(*) FROM booking_event_rejects')
            batch_count = cursor.fetchone()[0]
        if cdc_exists:
            cursor.execute('SELECT count(*) FROM cdc_quarantine_events')
            cdc_count = cursor.fetchone()[0]
    actual = [tuple(row[key] for key in ('event_date', 'currency_code', 'revenue_cents', 'paid_bookings', 'cancelled_bookings', 'source_events')) for row in payload.get('rows', [])]
    actual_eur = [tuple(row[key] for key in ('event_date', 'currency_code', 'revenue_cents', 'paid_bookings', 'cancelled_bookings', 'source_events')) for row in eur_payload.get('rows', [])]
    result = {'result': 'PASS', 'unauthenticated_status': denied, 'authenticated_status': status,
              'invalid_range_status': invalid, 'api_rows': len(actual), 'gold_rows': len(expected),
              'invalid_currency_status': invalid_currency, 'matches_gold': actual == expected,
              'eur_status': eur_status, 'eur_matches_gold': actual_eur == expected_eur,
              'currency_is_explicit': payload.get('freshness', {}).get('currency_code') == 'USD',
              'freshness_field_present': 'freshness' in payload,
              'cdc_backlog_visible': payload.get('freshness', {}).get('cdc', {}).get('state') == 'available' and
                                     isinstance(payload.get('freshness', {}).get('cdc', {}).get('backlog_records'), int),
              'quality_unauthenticated_status': quality_denied, 'quality_authenticated_status': quality_status,
              'quality_counts_match_sql': quality.get('batch_rejects') == batch_count and quality.get('cdc_quarantined') == cdc_count,
              'dashboard_status': dashboard_status,
              'dashboard_has_kpis_chart_and_quality': all(term in dashboard for term in ('Daily revenue trend', 'Rejected / quarantined', 'Quality rejects'))}
    if (denied != 401 or status != 200 or invalid != 400 or invalid_currency != 400 or actual != expected or
            eur_status != 200 or actual_eur != expected_eur or
            payload.get('freshness', {}).get('currency_code') != 'USD' or 'freshness' not in payload or
            not result['cdc_backlog_visible'] or payload['freshness']['cdc']['backlog_records'] != 0 or
            quality_denied != 401 or quality_status != 200 or quality.get('batch_rejects') != batch_count or
            quality.get('cdc_quarantined') != cdc_count or dashboard_status != 200 or
            not result['dashboard_has_kpis_chart_and_quality'] or 'Currency<select id="currency"' not in dashboard or
            'Kafka backlog' not in dashboard):
        result['result'] = 'FAIL'
        print(json.dumps(result))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == '__main__':
    sys.exit(main())
