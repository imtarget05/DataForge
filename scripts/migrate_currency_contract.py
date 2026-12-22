"""Add currency-aware amounts and daily mart keys to existing local databases."""
import os

import psycopg2

SOURCE_URL = os.getenv(
    'DATAFORGE_CDC_SOURCE_URL',
    'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge',
)
WAREHOUSE_URL = os.getenv(
    'DATAFORGE_DATABASE_URL',
    'postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge_warehouse',
)


def add_currency_check(cursor, table: str, constraint: str) -> None:
    cursor.execute(f'''
        DO $$ BEGIN
          IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = '{constraint}') THEN
            ALTER TABLE {table} ADD CONSTRAINT {constraint} CHECK (currency_code IN ('USD','EUR'));
          END IF;
        END $$
    ''')


def migrate_source() -> None:
    with psycopg2.connect(SOURCE_URL) as connection, connection.cursor() as cursor:
        cursor.execute("ALTER TABLE public.booking_events ADD COLUMN IF NOT EXISTS currency_code text NOT NULL DEFAULT 'USD'")
        add_currency_check(cursor, 'public.booking_events', 'booking_events_currency_supported')


def migrate_warehouse() -> None:
    with psycopg2.connect(WAREHOUSE_URL) as connection, connection.cursor() as cursor:
        cursor.execute("ALTER TABLE IF EXISTS public.booking_event_cdc ADD COLUMN IF NOT EXISTS currency_code text NOT NULL DEFAULT 'USD'")
        cursor.execute("SELECT to_regclass('public.booking_event_cdc') IS NOT NULL")
        if cursor.fetchone()[0]:
            add_currency_check(cursor, 'public.booking_event_cdc', 'booking_event_cdc_currency_supported')
        cursor.execute("ALTER TABLE public.canonical_booking_events ADD COLUMN IF NOT EXISTS currency_code text NOT NULL DEFAULT 'USD'")
        add_currency_check(cursor, 'public.canonical_booking_events', 'canonical_booking_events_currency_supported')

        cursor.execute("ALTER TABLE IF EXISTS public.fact_booking_state ADD COLUMN IF NOT EXISTS currency_code text NOT NULL DEFAULT 'USD'")
        cursor.execute("SELECT to_regclass('public.fact_booking_state') IS NOT NULL")
        fact_exists = cursor.fetchone()[0]
        if fact_exists:
            add_currency_check(cursor, 'public.fact_booking_state', 'fact_booking_state_currency_supported')
        cursor.execute("SELECT to_regclass('public.gold_daily_revenue') IS NOT NULL")
        gold_exists = cursor.fetchone()[0]
        if gold_exists:
            cursor.execute("ALTER TABLE public.gold_daily_revenue ADD COLUMN IF NOT EXISTS currency_code text NOT NULL DEFAULT 'USD'")
            add_currency_check(cursor, 'public.gold_daily_revenue', 'gold_daily_revenue_currency_supported')
            cursor.execute('ALTER TABLE public.gold_daily_revenue DROP CONSTRAINT IF EXISTS gold_daily_revenue_pkey')
            cursor.execute('ALTER TABLE public.gold_daily_revenue ADD PRIMARY KEY (event_date,currency_code)')


if __name__ == '__main__':
    migrate_source()
    migrate_warehouse()
    print('Currency contract migration completed for source and warehouse')
