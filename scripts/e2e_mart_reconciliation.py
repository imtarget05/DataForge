"""Assert dimensional booking facts and Gold daily totals in the local warehouse."""
import json
import os
import sys

import psycopg2


def main() -> int:
    url = os.environ.get('DATAFORGE_DATABASE_URL')
    if not url:
        raise SystemExit('Set DATAFORGE_DATABASE_URL to the warehouse database')
    with psycopg2.connect(url) as connection, connection.cursor() as cursor:
        cursor.execute('''
            SELECT currency_code, count(*), count(DISTINCT booking_id),
                   sum(CASE WHEN booking_status='paid' THEN amount_cents ELSE 0 END),
                   sum((booking_status='paid')::int), sum((booking_status='cancelled')::int),
                   sum(source_events)
              FROM fact_booking_state GROUP BY currency_code ORDER BY currency_code
        ''')
        facts_by_currency = {row[0]: row[1:] for row in cursor.fetchall()}
        cursor.execute('''
            SELECT currency_code, count(*), sum(revenue_cents), sum(paid_bookings),
                   sum(cancelled_bookings), sum(source_events)
              FROM gold_daily_revenue GROUP BY currency_code ORDER BY currency_code
        ''')
        daily_by_currency = {row[0]: row[1:] for row in cursor.fetchall()}
        cursor.execute('''
            SELECT count(*) FROM fact_booking_state f
              LEFT JOIN dim_date d ON d.date_key=f.date_key WHERE d.date_key IS NULL
        ''')
        orphan_dates = cursor.fetchone()[0]
    result = {
        'result': 'PASS', 'fact_by_currency': facts_by_currency,
        'gold_by_currency': daily_by_currency, 'orphan_date_keys': orphan_dates,
    }
    expected_facts = {'EUR': (1, 1, 490_000, 1, 0, 1), 'USD': (4, 4, 1_090_000, 3, 1, 4)}
    expected_gold = {'EUR': (1, 490_000, 1, 0, 1), 'USD': (1, 1_090_000, 3, 1, 4)}
    if facts_by_currency != expected_facts or daily_by_currency != expected_gold or orphan_dates:
        result['result'] = 'FAIL'
        print(json.dumps(result, default=str))
        return 1
    print(json.dumps(result, default=str))
    return 0


if __name__ == '__main__':
    sys.exit(main())
