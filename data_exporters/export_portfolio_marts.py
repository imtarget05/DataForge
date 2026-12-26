"""Publish versioned synthetic portfolio marts in a dedicated warehouse schema."""
from __future__ import annotations

import hashlib
import json
import os
from contextlib import closing

import pandas as pd

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


CONTRACT_VERSION = 'portfolio-star-v1'
SCHEMA = 'dataforge_portfolio'
TABLES = (
    'dim_date', 'dim_product', 'dim_customer', 'dim_warehouse',
    'fact_sales_order_line', 'mart_sales_performance',
    'mart_customer_analytics', 'mart_demand_daily', 'mart_inventory_snapshot',
)
TABLE_KEYS = {
    'dim_date': ['date_key'],
    'dim_product': ['product_key'],
    'dim_customer': ['customer_key'],
    'dim_warehouse': ['warehouse_key'],
    'fact_sales_order_line': ['order_line_id'],
    'mart_sales_performance': ['date_key', 'product_key', 'currency_code'],
    'mart_customer_analytics': ['customer_key', 'currency_code'],
    'mart_demand_daily': ['date_key', 'product_key'],
    'mart_inventory_snapshot': ['date_key', 'product_key', 'warehouse_key'],
}


def batch_id(marts: dict[str, pd.DataFrame]) -> str:
    """Return a stable digest for one complete mart snapshot and contract."""
    if not isinstance(marts, dict) or set(marts) != set(TABLES):
        raise ValueError('invalid_portfolio_mart_snapshot')
    digest = hashlib.sha256((CONTRACT_VERSION + '\n').encode())
    for name in TABLES:
        frame = marts[name]
        if not isinstance(frame, pd.DataFrame):
            raise ValueError('invalid_portfolio_mart_snapshot')
        if not set(TABLE_KEYS[name]) <= set(frame.columns):
            raise ValueError('invalid_portfolio_mart_snapshot')
        ordered = frame.sort_values(TABLE_KEYS[name], kind='stable').reset_index(drop=True)
        payload = ordered.to_csv(index=False, lineterminator='\n').encode('utf-8')
        digest.update(name.encode('ascii') + b'\0' + payload)
    return digest.hexdigest()


def _versioned_rows(marts: dict[str, pd.DataFrame], name: str, columns: list[str],
                    identifier: str) -> list[tuple]:
    frame = marts[name]
    if not set(columns) <= set(frame.columns):
        raise ValueError('invalid_portfolio_mart_snapshot')
    return [(identifier, *row) for row in frame[columns].itertuples(index=False, name=None)]


def _schema_statements() -> list[str]:
    """Create append-only snapshot tables and read-only current-batch views."""
    statements = [f'CREATE SCHEMA IF NOT EXISTS {SCHEMA}']
    statements.extend([
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.batch_runs (
            batch_id text PRIMARY KEY,
            contract_version text NOT NULL,
            output_counts jsonb NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now()
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_date (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id),
            date_key date NOT NULL, calendar_year smallint NOT NULL,
            calendar_quarter smallint NOT NULL CHECK (calendar_quarter BETWEEN 1 AND 4),
            calendar_month smallint NOT NULL CHECK (calendar_month BETWEEN 1 AND 12),
            day_of_month smallint NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
            day_of_week smallint NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
            PRIMARY KEY (batch_id, date_key)
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_product (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id),
            product_key integer NOT NULL, product_id text NOT NULL,
            product_name text NOT NULL, product_category text NOT NULL,
            PRIMARY KEY (batch_id, product_key), UNIQUE (batch_id, product_id)
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_customer (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id),
            customer_key integer NOT NULL, customer_id text NOT NULL,
            customer_segment text NOT NULL, customer_region text NOT NULL,
            PRIMARY KEY (batch_id, customer_key), UNIQUE (batch_id, customer_id)
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_warehouse (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id),
            warehouse_key integer NOT NULL, warehouse_id text NOT NULL,
            PRIMARY KEY (batch_id, warehouse_key), UNIQUE (batch_id, warehouse_id)
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.fact_sales_order_line (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id),
            order_line_id text NOT NULL, order_id text NOT NULL, date_key date NOT NULL,
            product_key integer NOT NULL, customer_key integer NOT NULL,
            warehouse_key integer NOT NULL, currency_code text NOT NULL CHECK (currency_code IN ('USD','EUR')),
            quantity bigint NOT NULL CHECK (quantity > 0), unit_price_cents bigint NOT NULL CHECK (unit_price_cents >= 0),
            gross_cents bigint NOT NULL CHECK (gross_cents >= 0), discount_cents bigint NOT NULL CHECK (discount_cents >= 0),
            net_cents bigint NOT NULL CHECK (net_cents >= 0), status text NOT NULL CHECK (status IN ('paid','cancelled')),
            paid_quantity bigint NOT NULL CHECK (paid_quantity >= 0),
            paid_revenue_cents bigint NOT NULL CHECK (paid_revenue_cents >= 0),
            PRIMARY KEY (batch_id, order_line_id),
            FOREIGN KEY (batch_id, date_key) REFERENCES {SCHEMA}.dim_date(batch_id, date_key),
            FOREIGN KEY (batch_id, product_key) REFERENCES {SCHEMA}.dim_product(batch_id, product_key),
            FOREIGN KEY (batch_id, customer_key) REFERENCES {SCHEMA}.dim_customer(batch_id, customer_key),
            FOREIGN KEY (batch_id, warehouse_key) REFERENCES {SCHEMA}.dim_warehouse(batch_id, warehouse_key)
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.mart_sales_performance (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id), date_key date NOT NULL,
            product_key integer NOT NULL, currency_code text NOT NULL CHECK (currency_code IN ('USD','EUR')),
            ordered_units bigint NOT NULL CHECK (ordered_units >= 0), paid_units bigint NOT NULL CHECK (paid_units >= 0),
            revenue_cents bigint NOT NULL CHECK (revenue_cents >= 0), paid_orders bigint NOT NULL CHECK (paid_orders >= 0),
            cancelled_lines bigint NOT NULL CHECK (cancelled_lines >= 0),
            PRIMARY KEY (batch_id, date_key, product_key, currency_code),
            FOREIGN KEY (batch_id, date_key) REFERENCES {SCHEMA}.dim_date(batch_id, date_key),
            FOREIGN KEY (batch_id, product_key) REFERENCES {SCHEMA}.dim_product(batch_id, product_key)
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.mart_customer_analytics (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id), customer_key integer NOT NULL,
            currency_code text NOT NULL CHECK (currency_code IN ('USD','EUR')),
            paid_orders bigint NOT NULL CHECK (paid_orders >= 0), paid_lines bigint NOT NULL CHECK (paid_lines >= 0),
            paid_revenue_cents bigint NOT NULL CHECK (paid_revenue_cents >= 0),
            cancelled_lines bigint NOT NULL CHECK (cancelled_lines >= 0),
            PRIMARY KEY (batch_id, customer_key, currency_code),
            FOREIGN KEY (batch_id, customer_key) REFERENCES {SCHEMA}.dim_customer(batch_id, customer_key)
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.mart_demand_daily (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id), date_key date NOT NULL,
            product_key integer NOT NULL, ordered_units bigint NOT NULL CHECK (ordered_units >= 0),
            distinct_orders bigint NOT NULL CHECK (distinct_orders >= 0),
            PRIMARY KEY (batch_id, date_key, product_key),
            FOREIGN KEY (batch_id, date_key) REFERENCES {SCHEMA}.dim_date(batch_id, date_key),
            FOREIGN KEY (batch_id, product_key) REFERENCES {SCHEMA}.dim_product(batch_id, product_key)
        )''',
        f'''CREATE TABLE IF NOT EXISTS {SCHEMA}.mart_inventory_snapshot (
            batch_id text NOT NULL REFERENCES {SCHEMA}.batch_runs(batch_id), date_key date NOT NULL,
            product_key integer NOT NULL, warehouse_key integer NOT NULL,
            on_hand_quantity bigint NOT NULL CHECK (on_hand_quantity >= 0),
            reserved_quantity bigint NOT NULL CHECK (reserved_quantity >= 0),
            available_quantity bigint NOT NULL CHECK (available_quantity >= 0),
            PRIMARY KEY (batch_id, date_key, product_key, warehouse_key),
            FOREIGN KEY (batch_id, date_key) REFERENCES {SCHEMA}.dim_date(batch_id, date_key),
            FOREIGN KEY (batch_id, product_key) REFERENCES {SCHEMA}.dim_product(batch_id, product_key),
            FOREIGN KEY (batch_id, warehouse_key) REFERENCES {SCHEMA}.dim_warehouse(batch_id, warehouse_key)
        )''',
    ])
    for table in TABLES:
        statements.append(
            f'''CREATE OR REPLACE VIEW {SCHEMA}.current_{table} AS
                SELECT snapshot.* FROM {SCHEMA}.{table} AS snapshot
                JOIN (SELECT batch_id FROM {SCHEMA}.batch_runs
                       ORDER BY created_at DESC, batch_id DESC LIMIT 1) AS current_batch
                  USING (batch_id)''')
    return statements


@data_exporter
def export_portfolio_marts(marts: dict[str, pd.DataFrame], **kwargs) -> None:
    """Publish one immutable, idempotent mart snapshot into its own schema."""
    del kwargs
    identifier = batch_id(marts)
    output_counts = {name: len(marts[name]) for name in TABLES}
    database_url = os.getenv('DATAFORGE_DATABASE_URL')
    if not database_url:
        raise RuntimeError('DATAFORGE_DATABASE_URL is required for portfolio mart publication')

    rows = {
        'dim_date': _versioned_rows(marts, 'dim_date', [
            'date_key', 'calendar_year', 'calendar_quarter', 'calendar_month',
            'day_of_month', 'day_of_week'], identifier),
        'dim_product': _versioned_rows(marts, 'dim_product', [
            'product_key', 'product_id', 'product_name', 'product_category'], identifier),
        'dim_customer': _versioned_rows(marts, 'dim_customer', [
            'customer_key', 'customer_id', 'customer_segment', 'customer_region'], identifier),
        'dim_warehouse': _versioned_rows(marts, 'dim_warehouse', [
            'warehouse_key', 'warehouse_id'], identifier),
        'fact_sales_order_line': _versioned_rows(marts, 'fact_sales_order_line', [
            'order_line_id', 'order_id', 'date_key', 'product_key', 'customer_key',
            'warehouse_key', 'currency_code', 'quantity', 'unit_price_cents',
            'gross_cents', 'discount_cents', 'net_cents', 'status', 'paid_quantity',
            'paid_revenue_cents'], identifier),
        'mart_sales_performance': _versioned_rows(marts, 'mart_sales_performance', [
            'date_key', 'product_key', 'currency_code', 'ordered_units', 'paid_units',
            'revenue_cents', 'paid_orders', 'cancelled_lines'], identifier),
        'mart_customer_analytics': _versioned_rows(marts, 'mart_customer_analytics', [
            'customer_key', 'currency_code', 'paid_orders', 'paid_lines',
            'paid_revenue_cents', 'cancelled_lines'], identifier),
        'mart_demand_daily': _versioned_rows(marts, 'mart_demand_daily', [
            'date_key', 'product_key', 'ordered_units', 'distinct_orders'], identifier),
        'mart_inventory_snapshot': _versioned_rows(marts, 'mart_inventory_snapshot', [
            'date_key', 'product_key', 'warehouse_key', 'on_hand_quantity',
            'reserved_quantity', 'available_quantity'], identifier),
    }

    import psycopg2
    from psycopg2.extras import execute_values

    with closing(psycopg2.connect(database_url)) as connection, connection, connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext('dataforge.portfolio_marts'))")
        for statement in _schema_statements():
            cursor.execute(statement)
        cursor.execute(
            f'''INSERT INTO {SCHEMA}.batch_runs(batch_id, contract_version, output_counts)
                VALUES (%s, %s, %s::jsonb) ON CONFLICT (batch_id) DO NOTHING''',
            (identifier, CONTRACT_VERSION, json.dumps(output_counts, sort_keys=True)),
        )
        inserted_batch = cursor.rowcount != 0

        specs = {
            'dim_date': ('batch_id,date_key,calendar_year,calendar_quarter,calendar_month,day_of_month,day_of_week', 7),
            'dim_product': ('batch_id,product_key,product_id,product_name,product_category', 5),
            'dim_customer': ('batch_id,customer_key,customer_id,customer_segment,customer_region', 5),
            'dim_warehouse': ('batch_id,warehouse_key,warehouse_id', 3),
            'fact_sales_order_line': ('batch_id,order_line_id,order_id,date_key,product_key,customer_key,warehouse_key,currency_code,quantity,unit_price_cents,gross_cents,discount_cents,net_cents,status,paid_quantity,paid_revenue_cents', 16),
            'mart_sales_performance': ('batch_id,date_key,product_key,currency_code,ordered_units,paid_units,revenue_cents,paid_orders,cancelled_lines', 9),
            'mart_customer_analytics': ('batch_id,customer_key,currency_code,paid_orders,paid_lines,paid_revenue_cents,cancelled_lines', 7),
            'mart_demand_daily': ('batch_id,date_key,product_key,ordered_units,distinct_orders', 5),
            'mart_inventory_snapshot': ('batch_id,date_key,product_key,warehouse_key,on_hand_quantity,reserved_quantity,available_quantity', 7),
        }
        if inserted_batch:
            for table in TABLES:
                columns, _count = specs[table]
                if rows[table]:
                    execute_values(
                        cursor,
                        f'INSERT INTO {SCHEMA}.{table} ({columns}) VALUES %s ON CONFLICT DO NOTHING',
                        rows[table],
                    )
        for table in TABLES:
            cursor.execute(f'SELECT count(*) FROM {SCHEMA}.{table} WHERE batch_id=%s',
                           (identifier,))
            if cursor.fetchone()[0] != output_counts[table]:
                raise RuntimeError('portfolio_mart_publication_count_mismatch')
