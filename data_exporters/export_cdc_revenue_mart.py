"""Idempotently rebuild the CDC booking fact and affected currency/day Gold rows."""
from __future__ import annotations

import os
from datetime import date

import pandas as pd

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

MAX_GOLD_REVENUE_CENTS = 2**63 - 1
MAX_GOLD_COUNT = 2**31 - 1


def _validate_gold_aggregate_limits(active: pd.DataFrame) -> None:
    totals: dict[tuple[str, str], list[int]] = {}
    for row in active[['event_date', 'booking_status', 'amount_cents',
                       'currency_code', 'source_events']].itertuples(index=False):
        event_date, booking_status, amount_cents, currency_code, source_events = row
        key = (str(event_date), currency_code)
        values = totals.setdefault(key, [0, 0, 0, 0])
        if booking_status == 'paid':
            values[0] += int(amount_cents)
            values[1] += 1
        elif booking_status == 'cancelled':
            values[2] += 1
        else:
            raise ValueError('invalid_cdc_booking_status')
        values[3] += int(source_events)
        if values[0] > MAX_GOLD_REVENUE_CENTS or any(
                count > MAX_GOLD_COUNT for count in values[1:]):
            raise ValueError('cdc_gold_aggregate_overflow')


def _validate_gold_rows_limits(gold_rows) -> None:
    for row in gold_rows:
        _, _, revenue_cents, paid_bookings, cancelled_bookings, source_events = row
        if (revenue_cents < 0 or revenue_cents > MAX_GOLD_REVENUE_CENTS or
                any(count < 0 or count > MAX_GOLD_COUNT
                    for count in (paid_bookings, cancelled_bookings, source_events))):
            raise ValueError('cdc_gold_aggregate_overflow')


@data_exporter
def export_cdc_revenue_mart(df: pd.DataFrame, **kwargs) -> None:
    database_url = os.getenv('DATAFORGE_DATABASE_URL')
    if not database_url:
        raise RuntimeError('DATAFORGE_DATABASE_URL is required for the CDC-to-mart pipeline')
    start_date, end_date = os.getenv('DATAFORGE_REPLAY_START_DATE'), os.getenv('DATAFORGE_REPLAY_END_DATE')
    if bool(start_date) != bool(end_date):
        raise ValueError('Replay requires both start and end dates')
    full_snapshot = not start_date
    active = df[~df['is_deleted']].copy()
    _validate_gold_aggregate_limits(active)
    active['revenue_cents'] = active['amount_cents'].where(active.booking_status == 'paid', 0)
    active['paid_bookings'] = (active.booking_status == 'paid').astype('int64')
    active['cancelled_bookings'] = (active.booking_status == 'cancelled').astype('int64')
    state_rows = [tuple(row) for row in active[['booking_id','event_date','booking_status','amount_cents','currency_code','source_events']].itertuples(index=False, name=None)]
    changed_ids = [str(item) for item in df['booking_id'].tolist()]
    import psycopg2
    from psycopg2.extras import execute_values
    with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
        # Serialize competing full and bounded writers before reading old grains.
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext('dataforge.cdc_gold_daily_revenue'))")
        cursor.execute('''CREATE TABLE IF NOT EXISTS dim_date (
            date_key date PRIMARY KEY, calendar_year smallint NOT NULL,
            calendar_quarter smallint NOT NULL CHECK (calendar_quarter BETWEEN 1 AND 4),
            calendar_month smallint NOT NULL CHECK (calendar_month BETWEEN 1 AND 12),
            day_of_month smallint NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
            day_of_week smallint NOT NULL CHECK (day_of_week BETWEEN 1 AND 7))''')
        cursor.execute('''CREATE TABLE IF NOT EXISTS cdc_fact_booking_state (
            booking_id text PRIMARY KEY, date_key date NOT NULL REFERENCES dim_date(date_key),
            booking_status text NOT NULL CHECK (booking_status IN ('paid','cancelled')),
            amount_cents bigint NOT NULL CHECK (amount_cents >= 0),
            currency_code text NOT NULL CHECK (currency_code IN ('USD','EUR')),
            source_events integer NOT NULL CHECK (source_events > 0),
            updated_at timestamptz NOT NULL DEFAULT now())''')
        cursor.execute('''CREATE TABLE IF NOT EXISTS cdc_gold_daily_revenue (
            event_date date NOT NULL, currency_code text NOT NULL CHECK (currency_code IN ('USD','EUR')),
            revenue_cents bigint NOT NULL CHECK (revenue_cents >= 0),
            paid_bookings integer NOT NULL CHECK (paid_bookings >= 0),
            cancelled_bookings integer NOT NULL CHECK (cancelled_bookings >= 0),
            source_events integer NOT NULL CHECK (source_events >= 0),
            updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (event_date,currency_code))''')
        affected_keys: set[tuple[str, str]] = set()
        if not full_snapshot and changed_ids:
            cursor.execute('''SELECT DISTINCT date_key::text,currency_code FROM cdc_fact_booking_state
                               WHERE booking_id=ANY(%s)''', (changed_ids,))
            affected_keys.update((row[0], row[1]) for row in cursor.fetchall())
        if full_snapshot:
            cursor.execute('SELECT DISTINCT event_date::text,currency_code FROM cdc_gold_daily_revenue')
            affected_keys.update((row[0], row[1]) for row in cursor.fetchall())
        if state_rows:
            execute_values(cursor, '''INSERT INTO dim_date(date_key,calendar_year,calendar_quarter,calendar_month,day_of_month,day_of_week)
                VALUES %s ON CONFLICT (date_key) DO NOTHING''', [
                (str(row[1]), date.fromisoformat(str(row[1])).year,
                 (date.fromisoformat(str(row[1])).month - 1) // 3 + 1, date.fromisoformat(str(row[1])).month,
                 date.fromisoformat(str(row[1])).day, date.fromisoformat(str(row[1])).isoweekday()) for row in state_rows])
            execute_values(cursor, '''INSERT INTO cdc_fact_booking_state
                (booking_id,date_key,booking_status,amount_cents,currency_code,source_events) VALUES %s
                ON CONFLICT (booking_id) DO UPDATE SET date_key=EXCLUDED.date_key,
                  booking_status=EXCLUDED.booking_status,amount_cents=EXCLUDED.amount_cents,
                  currency_code=EXCLUDED.currency_code,source_events=EXCLUDED.source_events,updated_at=now()''', state_rows)
        if full_snapshot:
            cursor.execute('''CREATE TEMP TABLE incoming_cdc_booking_ids(booking_id text PRIMARY KEY) ON COMMIT DROP''')
            active_ids = active['booking_id'].astype(str).tolist()
            if active_ids:
                execute_values(cursor, 'INSERT INTO incoming_cdc_booking_ids(booking_id) VALUES %s ON CONFLICT DO NOTHING', [(item,) for item in active_ids])
            cursor.execute('''DELETE FROM cdc_fact_booking_state f WHERE NOT EXISTS
                (SELECT 1 FROM incoming_cdc_booking_ids i WHERE i.booking_id=f.booking_id)''')
        elif changed_ids:
            # Tombstones are included in df but intentionally excluded from active facts.
            deleted_ids = df.loc[df['is_deleted'], 'booking_id'].astype(str).tolist()
            if deleted_ids:
                cursor.execute('DELETE FROM cdc_fact_booking_state WHERE booking_id=ANY(%s)', (deleted_ids,))
        affected_keys.update((str(row[1]), row[4]) for row in state_rows)
        if full_snapshot:
            cursor.execute('DELETE FROM cdc_gold_daily_revenue')
            cursor.execute('''SELECT date_key::text,currency_code,
                COALESCE(sum(amount_cents) FILTER (WHERE booking_status='paid'),0),
                count(*) FILTER (WHERE booking_status='paid'),count(*) FILTER (WHERE booking_status='cancelled'),
                COALESCE(sum(source_events),0)
                FROM cdc_fact_booking_state GROUP BY date_key,currency_code''')
            gold_rows = cursor.fetchall()
        else:
            gold_rows = []
            for event_date, currency_code in sorted(affected_keys):
                cursor.execute('''SELECT COALESCE(sum(amount_cents) FILTER (WHERE booking_status='paid'),0),
                    count(*) FILTER (WHERE booking_status='paid'),count(*) FILTER (WHERE booking_status='cancelled'),
                    COALESCE(sum(source_events),0) FROM cdc_fact_booking_state
                    WHERE date_key=%s::date AND currency_code=%s''', (event_date,currency_code))
                metrics = cursor.fetchone()
                if metrics[3] == 0:
                    cursor.execute('DELETE FROM cdc_gold_daily_revenue WHERE event_date=%s::date AND currency_code=%s', (event_date,currency_code))
                else:
                    gold_rows.append((event_date,currency_code,*metrics))
        _validate_gold_rows_limits(gold_rows)
        if gold_rows:
            execute_values(cursor, '''INSERT INTO cdc_gold_daily_revenue
                (event_date,currency_code,revenue_cents,paid_bookings,cancelled_bookings,source_events) VALUES %s
                ON CONFLICT (event_date,currency_code) DO UPDATE SET revenue_cents=EXCLUDED.revenue_cents,
                  paid_bookings=EXCLUDED.paid_bookings,cancelled_bookings=EXCLUDED.cancelled_bookings,
                  source_events=EXCLUDED.source_events,updated_at=now()''', gold_rows)
        from gold_publication import validate_publication
        validate_publication(cursor, start_date, end_date, affected_keys, changed_ids)
