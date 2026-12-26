"""Build deterministic star-schema marts from synthetic order-line inputs.

This contract is intentionally separate from the booking CDC schema. It
provides a checked local fixture shape for product, customer, inventory and
demand marts without pretending those fields exist in the current CDC source.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from numbers import Integral

import pandas as pd


ORDER_LINE_COLUMNS = {
    'order_id', 'order_line_id', 'product_id', 'product_name', 'product_category',
    'customer_id', 'customer_segment', 'customer_region', 'warehouse_id',
    'ordered_at', 'quantity', 'unit_price_cents', 'discount_cents',
    'currency_code', 'status',
}
INVENTORY_COLUMNS = {
    'snapshot_date', 'product_id', 'warehouse_id', 'on_hand_quantity',
    'reserved_quantity',
}
SUPPORTED_CURRENCIES = {'USD', 'EUR'}
SUPPORTED_ORDER_STATUSES = {'paid', 'cancelled'}
MAX_INTEGER = 2**63 - 1
MAX_DENSE_DEMAND_ROWS = 1_000_000


def _require_columns(frame: pd.DataFrame, required: set[str], code: str) -> pd.DataFrame:
    if not isinstance(frame, pd.DataFrame) or not required <= set(frame.columns):
        raise ValueError(code)
    return frame[list(sorted(required))].copy()


def _identifier(value, code: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(code)
    return value


def _integer(value, code: str, *, minimum: int = 0) -> int:
    if (isinstance(value, bool) or not isinstance(value, Integral) or
            value < minimum or value > MAX_INTEGER):
        raise ValueError(code)
    return int(value)


def _utc_order_date(value) -> date:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            raise ValueError('invalid_ordered_at') from None
    if (not isinstance(value, datetime) or value.tzinfo is None or
            value.utcoffset() is None):
        raise ValueError('order_time_must_include_timezone')
    return value.astimezone(timezone.utc).date()


def _reject_aggregate_overflow(frame: pd.DataFrame, grain: list[str], metric: str) -> None:
    # Pandas may wrap a signed int64 group sum before it reaches a SQL bigint.
    for _, group in frame.groupby(grain, sort=False):
        if sum(int(value) for value in group[metric]) > MAX_INTEGER:
            raise ValueError('portfolio_mart_aggregate_overflow')


def build_portfolio_marts(order_lines: pd.DataFrame,
                          inventory_snapshots: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Return dimensions and Sales/Customer/Inventory/Demand marts.

    Grain and metric rules:
    - `fact_sales_order_line`: one current source row per order line.
    - paid line revenue is quantity * unit price - discount; cancelled lines
      contribute zero revenue and zero paid units.
    - demand is gross quantity ordered on the original order date. A later
      cancellation does not erase the demand signal. Each product gets one
      daily row from its first through last observed order date; missing dates
      inside that observed window have zero units and orders. Product lifecycle
      dates are not inferred from order history.
    - all money aggregates retain currency in their grain; no implicit FX.
    - inventory is an on-hand snapshot, with available = on-hand - reserved.
    """
    lines = _require_columns(order_lines, ORDER_LINE_COLUMNS,
                             'missing_order_line_columns')
    inventory = _require_columns(inventory_snapshots, INVENTORY_COLUMNS,
                                 'missing_inventory_columns')
    if lines.empty:
        raise ValueError('empty_order_line_input')
    if inventory.empty:
        raise ValueError('empty_inventory_input')

    normalized = []
    for row in lines.to_dict(orient='records'):
        item = {
            'order_id': _identifier(row['order_id'], 'invalid_order_id'),
            'order_line_id': _identifier(row['order_line_id'], 'invalid_order_line_id'),
            'product_id': _identifier(row['product_id'], 'invalid_product_id'),
            'product_name': _identifier(row['product_name'], 'invalid_product_name'),
            'product_category': _identifier(row['product_category'], 'invalid_product_category'),
            'customer_id': _identifier(row['customer_id'], 'invalid_customer_id'),
            'customer_segment': _identifier(row['customer_segment'], 'invalid_customer_segment'),
            'customer_region': _identifier(row['customer_region'], 'invalid_customer_region'),
            'warehouse_id': _identifier(row['warehouse_id'], 'invalid_warehouse_id'),
            'order_date': _utc_order_date(row['ordered_at']),
            'quantity': _integer(row['quantity'], 'invalid_order_quantity', minimum=1),
            'unit_price_cents': _integer(row['unit_price_cents'], 'invalid_unit_price_cents'),
            'discount_cents': _integer(row['discount_cents'], 'invalid_discount_cents'),
            'currency_code': row['currency_code'],
            'status': row['status'],
        }
        if item['currency_code'] not in SUPPORTED_CURRENCIES:
            raise ValueError('unsupported_order_currency')
        if item['status'] not in SUPPORTED_ORDER_STATUSES:
            raise ValueError('unsupported_order_status')
        gross = item['quantity'] * item['unit_price_cents']
        if gross > MAX_INTEGER or item['discount_cents'] > gross:
            raise ValueError('invalid_order_line_amount')
        item['gross_cents'] = gross
        item['net_cents'] = gross - item['discount_cents']
        normalized.append(item)
    facts = pd.DataFrame(normalized)
    if facts['order_line_id'].duplicated().any():
        raise ValueError('duplicate_order_line_id')

    normalized_inventory = []
    for row in inventory.to_dict(orient='records'):
        product_id = _identifier(row['product_id'], 'invalid_inventory_product_id')
        warehouse_id = _identifier(row['warehouse_id'], 'invalid_inventory_warehouse_id')
        snapshot = row['snapshot_date']
        if isinstance(snapshot, datetime):
            if snapshot.tzinfo is None or snapshot.utcoffset() is None:
                raise ValueError('inventory_snapshot_must_include_timezone')
            snapshot = snapshot.astimezone(timezone.utc).date()
        elif isinstance(snapshot, str):
            try:
                snapshot = date.fromisoformat(snapshot)
            except ValueError:
                raise ValueError('invalid_inventory_snapshot_date') from None
            if snapshot.isoformat() != row['snapshot_date']:
                raise ValueError('invalid_inventory_snapshot_date')
        elif not isinstance(snapshot, date):
            raise ValueError('invalid_inventory_snapshot_date')
        on_hand = _integer(row['on_hand_quantity'], 'invalid_on_hand_quantity')
        reserved = _integer(row['reserved_quantity'], 'invalid_reserved_quantity')
        if reserved > on_hand:
            raise ValueError('reserved_inventory_exceeds_on_hand')
        normalized_inventory.append({
            'date_key': snapshot, 'product_id': product_id,
            'warehouse_id': warehouse_id, 'on_hand_quantity': on_hand,
            'reserved_quantity': reserved,
            'available_quantity': on_hand - reserved,
        })
    inventory_fact = pd.DataFrame(normalized_inventory)
    if inventory_fact.duplicated(['date_key', 'product_id', 'warehouse_id']).any():
        raise ValueError('duplicate_inventory_snapshot_grain')

    products = facts[['product_id', 'product_name', 'product_category']].drop_duplicates()
    if products.product_id.duplicated().any():
        raise ValueError('conflicting_product_dimension')
    products = products.sort_values('product_id').reset_index(drop=True)
    products.insert(0, 'product_key', range(1, len(products) + 1))

    customers = facts[['customer_id', 'customer_segment', 'customer_region']].drop_duplicates()
    if customers.customer_id.duplicated().any():
        raise ValueError('conflicting_customer_dimension')
    customers = customers.sort_values('customer_id').reset_index(drop=True)
    customers.insert(0, 'customer_key', range(1, len(customers) + 1))

    warehouse_ids = set(facts.warehouse_id) | set(inventory_fact.warehouse_id)
    warehouses = pd.DataFrame({'warehouse_id': sorted(warehouse_ids)})
    warehouses.insert(0, 'warehouse_key', range(1, len(warehouses) + 1))
    active_product_dates = set()
    dense_demand_rows = 0
    for _, product_rows in facts.groupby('product_id', sort=False):
        first_order_date = min(product_rows.order_date)
        last_order_date = max(product_rows.order_date)
        dense_demand_rows += (last_order_date - first_order_date).days + 1
        if dense_demand_rows > MAX_DENSE_DEMAND_ROWS:
            raise ValueError('portfolio_demand_dense_window_too_large')
        active_product_dates.update(
            timestamp.date() for timestamp in pd.date_range(
                first_order_date, last_order_date, freq='D'))
    date_keys = (set(facts.order_date) | set(inventory_fact.date_key) |
                 active_product_dates)
    dates = sorted(date_keys)
    dates_frame = pd.DataFrame({'date_key': dates})
    dates_frame['calendar_year'] = dates_frame.date_key.map(lambda value: value.year)
    dates_frame['calendar_quarter'] = dates_frame.date_key.map(lambda value: (value.month - 1) // 3 + 1)
    dates_frame['calendar_month'] = dates_frame.date_key.map(lambda value: value.month)
    dates_frame['day_of_month'] = dates_frame.date_key.map(lambda value: value.day)
    dates_frame['day_of_week'] = dates_frame.date_key.map(lambda value: value.isoweekday())

    facts = facts.merge(products[['product_key', 'product_id']], on='product_id', validate='many_to_one')
    facts = facts.merge(customers[['customer_key', 'customer_id']], on='customer_id', validate='many_to_one')
    facts = facts.merge(warehouses, on='warehouse_id', validate='many_to_one')
    facts['paid_quantity'] = facts.quantity.where(facts.status == 'paid', 0)
    facts['paid_revenue_cents'] = facts.net_cents.where(facts.status == 'paid', 0)
    for grain, metric in (
        (['order_date', 'product_key', 'currency_code'], 'quantity'),
        (['order_date', 'product_key', 'currency_code'], 'paid_quantity'),
        (['order_date', 'product_key', 'currency_code'], 'paid_revenue_cents'),
        (['customer_key', 'currency_code'], 'paid_revenue_cents'),
        (['order_date', 'product_key'], 'quantity'),
    ):
        _reject_aggregate_overflow(facts, grain, metric)
    fact_sales = facts[[
        'order_id', 'order_line_id', 'order_date', 'product_key', 'customer_key',
        'warehouse_key', 'currency_code', 'quantity', 'unit_price_cents',
        'gross_cents', 'discount_cents', 'net_cents', 'status', 'paid_quantity',
        'paid_revenue_cents',
    ]].rename(columns={'order_date': 'date_key'})

    sales = facts.groupby(
        ['order_date', 'product_key', 'currency_code'], as_index=False,
    ).agg(
        ordered_units=('quantity', 'sum'),
        cancelled_lines=('status', lambda values: int((values == 'cancelled').sum())),
    )
    paid_sales = facts.loc[facts.status == 'paid'].groupby(
        ['order_date', 'product_key', 'currency_code'], as_index=False,
    ).agg(
        paid_units=('quantity', 'sum'), revenue_cents=('paid_revenue_cents', 'sum'),
        paid_orders=('order_id', 'nunique'),
    )
    sales = sales.merge(paid_sales,
                        on=['order_date', 'product_key', 'currency_code'],
                        how='left', validate='one_to_one')
    sales[['paid_units', 'revenue_cents', 'paid_orders']] = sales[
        ['paid_units', 'revenue_cents', 'paid_orders']].fillna(0).astype('int64')
    sales = sales.rename(columns={'order_date': 'date_key'})

    customer = facts.groupby(
        ['customer_key', 'currency_code'], as_index=False,
    ).agg(
        cancelled_lines=('status', lambda values: int((values == 'cancelled').sum())),
    )
    paid_customers = facts.loc[facts.status == 'paid'].groupby(
        ['customer_key', 'currency_code'], as_index=False,
    ).agg(
        paid_orders=('order_id', 'nunique'), paid_lines=('order_line_id', 'count'),
        paid_revenue_cents=('paid_revenue_cents', 'sum'),
    )
    customer = customer.merge(paid_customers,
                              on=['customer_key', 'currency_code'],
                              how='left', validate='one_to_one')
    customer[['paid_orders', 'paid_lines', 'paid_revenue_cents']] = customer[
        ['paid_orders', 'paid_lines', 'paid_revenue_cents']].fillna(0).astype('int64')

    observed_demand = facts.groupby(
        ['order_date', 'product_key'], as_index=False,
    ).agg(
        ordered_units=('quantity', 'sum'),
        distinct_orders=('order_id', 'nunique'),
    ).rename(columns={'order_date': 'date_key'})
    active_product_windows = []
    for product_key, product_rows in facts.groupby('product_key', sort=True):
        first_order_date = min(product_rows.order_date)
        last_order_date = max(product_rows.order_date)
        active_product_windows.extend(
            {'date_key': timestamp.date(), 'product_key': int(product_key)}
            for timestamp in pd.date_range(first_order_date, last_order_date, freq='D'))
    demand = pd.DataFrame(active_product_windows).merge(
        observed_demand, on=['date_key', 'product_key'], how='left',
        validate='one_to_one')
    demand[['ordered_units', 'distinct_orders']] = demand[
        ['ordered_units', 'distinct_orders']].fillna(0).astype('int64')

    if set(inventory_fact.product_id) - set(products.product_id):
        raise ValueError('unknown_inventory_product')
    if set(inventory_fact.warehouse_id) - set(warehouses.warehouse_id):
        raise ValueError('unknown_inventory_warehouse')
    inventory_fact = inventory_fact.merge(
        products[['product_key', 'product_id']], on='product_id', validate='many_to_one',
    ).merge(warehouses, on='warehouse_id', validate='many_to_one')
    inventory_fact = inventory_fact[[
        'date_key', 'product_key', 'warehouse_key', 'on_hand_quantity',
        'reserved_quantity', 'available_quantity',
    ]].sort_values(['date_key', 'product_key', 'warehouse_key']).reset_index(drop=True)

    return {
        'dim_date': dates_frame,
        'dim_product': products,
        'dim_customer': customers,
        'dim_warehouse': warehouses,
        'fact_sales_order_line': fact_sales.sort_values('order_line_id').reset_index(drop=True),
        'mart_sales_performance': sales.sort_values(
            ['date_key', 'product_key', 'currency_code']).reset_index(drop=True),
        'mart_customer_analytics': customer.sort_values(
            ['customer_key', 'currency_code']).reset_index(drop=True),
        'mart_demand_daily': demand.sort_values(
            ['date_key', 'product_key']).reset_index(drop=True),
        'mart_inventory_snapshot': inventory_fact,
    }
