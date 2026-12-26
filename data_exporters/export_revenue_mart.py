from pandas import DataFrame
if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

@data_exporter
def export_revenue_mart(df: DataFrame, **kwargs) -> None:
    import os
    from datetime import date
    if df.empty:
        raise ValueError('empty_batch_snapshot')
    current = df.copy()
    current['revenue_cents'] = current['amount_cents'].where(current.booking_status == 'paid', 0)
    current['paid_bookings'] = (current.booking_status == 'paid').astype('int64')
    current['cancelled_bookings'] = (current.booking_status == 'cancelled').astype('int64')
    daily = current.groupby(['event_date', 'currency_code'], as_index=False).agg(
        revenue_cents=('revenue_cents', 'sum'),
        paid_bookings=('paid_bookings', 'sum'),
        cancelled_bookings=('cancelled_bookings', 'sum'),
        source_events=('source_events', 'sum'),
    )
    os.makedirs('artifacts', exist_ok=True)
    daily.to_csv('artifacts/gold_daily_revenue.csv', index=False)

    database_url = os.getenv('DATAFORGE_DATABASE_URL')
    if not database_url:
        return
    import psycopg2
    from psycopg2.extras import execute_values

    state_rows = [tuple(row) for row in current[['booking_id', 'event_date', 'booking_status', 'amount_cents', 'currency_code', 'source_events']].itertuples(index=False, name=None)]
    rows = [tuple(row) for row in daily[['event_date', 'currency_code', 'revenue_cents', 'paid_bookings', 'cancelled_bookings', 'source_events']].itertuples(index=False, name=None)]
    with psycopg2.connect(database_url) as connection:
        with connection.cursor() as cursor:
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS dim_date (
                    date_key date PRIMARY KEY,
                    calendar_year smallint NOT NULL,
                    calendar_quarter smallint NOT NULL CHECK (calendar_quarter BETWEEN 1 AND 4),
                    calendar_month smallint NOT NULL CHECK (calendar_month BETWEEN 1 AND 12),
                    day_of_month smallint NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
                    day_of_week smallint NOT NULL CHECK (day_of_week BETWEEN 1 AND 7)
                )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS fact_booking_state (
                    booking_id text PRIMARY KEY,
                    date_key date NOT NULL REFERENCES dim_date(date_key),
                    booking_status text NOT NULL CHECK (booking_status IN ('paid','cancelled')),
                    amount_cents bigint NOT NULL CHECK (amount_cents >= 0),
                    currency_code text NOT NULL CHECK (currency_code IN ('USD','EUR')),
                    source_events integer NOT NULL CHECK (source_events > 0),
                    updated_at timestamptz NOT NULL DEFAULT now()
                )
            ''')
            cursor.execute('''CREATE TEMP TABLE incoming_booking_state (
                booking_id text PRIMARY KEY,
                date_key date NOT NULL,
                booking_status text NOT NULL,
                amount_cents bigint NOT NULL,
                currency_code text NOT NULL,
                source_events integer NOT NULL
            ) ON COMMIT DROP''')
            if state_rows:
                execute_values(cursor, '''
                    INSERT INTO incoming_booking_state
                        (booking_id,date_key,booking_status,amount_cents,currency_code,source_events)
                    VALUES %s
                ''', state_rows)
                execute_values(cursor, '''
                    INSERT INTO dim_date(date_key,calendar_year,calendar_quarter,calendar_month,day_of_month,day_of_week)
                    VALUES %s ON CONFLICT (date_key) DO NOTHING
                ''', [(str(row[1]), date.fromisoformat(str(row[1])).year,
                       (date.fromisoformat(str(row[1])).month - 1) // 3 + 1,
                       date.fromisoformat(str(row[1])).month, date.fromisoformat(str(row[1])).day,
                       date.fromisoformat(str(row[1])).isoweekday()) for row in state_rows])
                execute_values(cursor, '''
                    INSERT INTO fact_booking_state(booking_id,date_key,booking_status,amount_cents,currency_code,source_events)
                    VALUES %s ON CONFLICT (booking_id) DO UPDATE SET
                      date_key=EXCLUDED.date_key, booking_status=EXCLUDED.booking_status,
                      amount_cents=EXCLUDED.amount_cents, currency_code=EXCLUDED.currency_code,
                      source_events=EXCLUDED.source_events, updated_at=now()
                ''', state_rows)
            cursor.execute('''
                DELETE FROM fact_booking_state f
                 WHERE NOT EXISTS (
                     SELECT 1 FROM incoming_booking_state i WHERE i.booking_id=f.booking_id
                 )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS gold_daily_revenue (
                    event_date date NOT NULL,
                    currency_code text NOT NULL CHECK (currency_code IN ('USD','EUR')),
                    revenue_cents bigint NOT NULL CHECK (revenue_cents >= 0),
                    paid_bookings integer NOT NULL CHECK (paid_bookings >= 0),
                    cancelled_bookings integer NOT NULL CHECK (cancelled_bookings >= 0),
                    source_events integer NOT NULL CHECK (source_events >= 0),
                    updated_at timestamptz NOT NULL DEFAULT now(),
                    PRIMARY KEY (event_date, currency_code)
                )
            ''')
            if rows:
                execute_values(cursor, '''
                    INSERT INTO gold_daily_revenue(event_date, currency_code, revenue_cents, paid_bookings, cancelled_bookings, source_events)
                    VALUES %s
                    ON CONFLICT (event_date, currency_code) DO UPDATE SET
                      revenue_cents=EXCLUDED.revenue_cents,
                      paid_bookings=EXCLUDED.paid_bookings,
                      cancelled_bookings=EXCLUDED.cancelled_bookings,
                      source_events=EXCLUDED.source_events,
                      updated_at=now()
                ''', rows)
            cursor.execute('''
                DELETE FROM gold_daily_revenue g
                 WHERE NOT EXISTS (
                     SELECT 1 FROM fact_booking_state f
                      WHERE f.date_key=g.event_date AND f.currency_code=g.currency_code
                 )
            ''')
