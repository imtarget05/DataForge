"""Load latest non-deleted booking state from the durable CDC canonical sink."""
from __future__ import annotations

import os
from datetime import date

import pandas as pd

MAX_REPLAY_WINDOW_CALENDAR_DAYS = 366

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_canonical_cdc(**kwargs) -> pd.DataFrame:
    database_url = os.getenv('DATAFORGE_DATABASE_URL')
    if not database_url:
        raise RuntimeError('DATAFORGE_DATABASE_URL is required for the CDC-to-mart pipeline')
    import psycopg2
    start_date = os.getenv('DATAFORGE_REPLAY_START_DATE') or None
    end_date = os.getenv('DATAFORGE_REPLAY_END_DATE') or None
    if bool(start_date) != bool(end_date):
        raise ValueError('Replay requires both start and end dates')
    if start_date:
        try:
            first, last = date.fromisoformat(start_date), date.fromisoformat(end_date)
        except ValueError:
            raise ValueError('invalid_replay_date') from None
        if first.isoformat() != start_date or last.isoformat() != end_date:
            raise ValueError('replay_date_not_canonical')
        if first > last or (last - first).days + 1 > MAX_REPLAY_WINDOW_CALENDAR_DAYS:
            raise ValueError('replay_window_out_of_bounds')
    with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute('''
            WITH affected AS (
                SELECT DISTINCT booking_id FROM canonical_booking_events
                 WHERE booking_id IS NOT NULL AND btrim(booking_id) <> ''
                   AND (%s::date IS NULL OR (event_time AT TIME ZONE 'UTC')::date BETWEEN %s::date AND %s::date)
            ), ranked AS (
                SELECT c.booking_id,c.event_type,c.amount_cents,c.currency_code,c.event_time,c.is_deleted,
                       row_number() OVER (
                           PARTITION BY c.booking_id
                           ORDER BY c.event_time DESC,c.updated_at DESC,c.source_partition DESC,c.source_offset DESC,c.event_id DESC
                       ) AS current_rank,
                       count(*) OVER (PARTITION BY c.booking_id) AS source_events
                  FROM canonical_booking_events c JOIN affected a USING (booking_id)
            )
            SELECT booking_id,(event_time AT TIME ZONE 'UTC')::date AS event_date,event_type AS booking_status,
                   amount_cents,currency_code,source_events,is_deleted
              FROM ranked WHERE current_rank=1 ORDER BY booking_id
        ''', (start_date,start_date,end_date))
        rows = cursor.fetchall()
    return pd.DataFrame(rows, columns=['booking_id','event_date','booking_status','amount_cents','currency_code','source_events','is_deleted'])


@test
def test_output(df: pd.DataFrame) -> None:
    required = {'booking_id', 'event_date', 'booking_status', 'amount_cents',
                'currency_code', 'source_events', 'is_deleted'}
    assert required <= set(df.columns)
    if df.empty:
        return
    assert df['booking_id'].is_unique
    assert df['booking_status'].isin(['paid','cancelled']).all()
    active = df[~df['is_deleted']]
    assert active['currency_code'].isin(['USD','EUR']).all()
    assert (active['amount_cents'] >= 0).all()
