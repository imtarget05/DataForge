"""Synthetic star-schema contract tests for the proposed portfolio marts."""
from __future__ import annotations

import unittest

import pandas as pd

from portfolio_marts import build_portfolio_marts


def sample_inputs():
    order_lines = pd.DataFrame([
        {
            'order_id': 'order-1', 'order_line_id': 'line-1', 'product_id': 'product-a',
            'product_name': 'Synthetic Mug', 'product_category': 'kitchen',
            'customer_id': 'customer-1', 'customer_segment': 'consumer',
            'customer_region': 'north', 'warehouse_id': 'warehouse-1',
            'ordered_at': '2026-12-20T23:30:00-02:00', 'quantity': 2,
            'unit_price_cents': 500, 'discount_cents': 100,
            'currency_code': 'USD', 'status': 'paid',
        },
        {
            'order_id': 'order-2', 'order_line_id': 'line-2', 'product_id': 'product-a',
            'product_name': 'Synthetic Mug', 'product_category': 'kitchen',
            'customer_id': 'customer-2', 'customer_segment': 'business',
            'customer_region': 'south', 'warehouse_id': 'warehouse-1',
            'ordered_at': '2026-12-21T08:00:00Z', 'quantity': 3,
            'unit_price_cents': 700, 'discount_cents': 0,
            'currency_code': 'EUR', 'status': 'cancelled',
        },
        {
            'order_id': 'order-3', 'order_line_id': 'line-3', 'product_id': 'product-b',
            'product_name': 'Synthetic Notebook', 'product_category': 'stationery',
            'customer_id': 'customer-1', 'customer_segment': 'consumer',
            'customer_region': 'north', 'warehouse_id': 'warehouse-2',
            'ordered_at': '2026-12-22T10:00:00Z', 'quantity': 4,
            'unit_price_cents': 250, 'discount_cents': 0,
            'currency_code': 'USD', 'status': 'paid',
        },
    ])
    inventory = pd.DataFrame([
        {'snapshot_date': '2026-12-19', 'product_id': 'product-a',
         'warehouse_id': 'warehouse-1', 'on_hand_quantity': 20, 'reserved_quantity': 4},
        {'snapshot_date': '2026-12-19', 'product_id': 'product-b',
         'warehouse_id': 'warehouse-2', 'on_hand_quantity': 10, 'reserved_quantity': 1},
    ])
    return order_lines, inventory


class PortfolioMartTests(unittest.TestCase):
    def test_dense_demand_window_is_bounded_before_materialization(self):
        from unittest.mock import patch

        lines, inventory = sample_inputs()
        with patch('portfolio_marts.MAX_DENSE_DEMAND_ROWS', 1), \
                self.assertRaisesRegex(ValueError, 'portfolio_demand_dense_window_too_large'):
            build_portfolio_marts(lines, inventory)

    def test_builds_unique_star_fact_and_currency_scoped_sales_mart(self):
        lines, inventory = sample_inputs()
        marts = build_portfolio_marts(lines, inventory)
        fact = marts['fact_sales_order_line']
        sales = marts['mart_sales_performance']
        self.assertEqual(len(fact), 3)
        self.assertTrue(fact.order_line_id.is_unique)
        self.assertTrue({'date_key', 'product_key', 'customer_key', 'warehouse_key'} <= set(fact))
        paid_usd = sales[(sales.date_key.astype(str) == '2026-12-21') &
                         (sales.currency_code == 'USD') &
                         (sales.product_key == fact.loc[fact.order_line_id == 'line-1', 'product_key'].item())]
        self.assertEqual(paid_usd.iloc[0].revenue_cents, 900)
        self.assertEqual(paid_usd.iloc[0].paid_units, 2)
        self.assertEqual(marts['dim_product'].product_key.tolist(), [1, 2])
        self.assertEqual(marts['dim_customer'].customer_key.tolist(), [1, 2])

    def test_demand_counts_gross_ordered_units_even_when_line_is_cancelled(self):
        lines, inventory = sample_inputs()
        marts = build_portfolio_marts(lines, inventory)
        product_key = marts['dim_product'].loc[
            marts['dim_product'].product_id == 'product-a', 'product_key'].item()
        demand = marts['mart_demand_daily']
        row = demand[(demand.date_key.astype(str) == '2026-12-21') &
                     (demand.product_key == product_key)].iloc[0]
        self.assertEqual(row.ordered_units, 5)
        self.assertEqual(row.distinct_orders, 2)

    def test_demand_materializes_zero_days_inside_observed_product_window(self):
        lines, inventory = sample_inputs()
        later_order = lines.iloc[[0]].copy()
        later_order['order_id'] = 'order-4'
        later_order['order_line_id'] = 'line-4'
        later_order['ordered_at'] = '2026-12-23T12:00:00Z'
        lines = pd.concat([lines, later_order], ignore_index=True)
        marts = build_portfolio_marts(lines, inventory)
        product_key = marts['dim_product'].loc[
            marts['dim_product'].product_id == 'product-a', 'product_key'].item()
        demand = marts['mart_demand_daily']
        product_demand = demand[demand.product_key == product_key].sort_values('date_key')
        self.assertEqual(product_demand.date_key.astype(str).tolist(), [
            '2026-12-21', '2026-12-22', '2026-12-23'])
        zero_day = product_demand[product_demand.date_key.astype(str) == '2026-12-22'].iloc[0]
        self.assertEqual(zero_day.ordered_units, 0)
        self.assertEqual(zero_day.distinct_orders, 0)

    def test_customer_and_inventory_marts_preserve_currency_and_snapshot_grain(self):
        lines, inventory = sample_inputs()
        marts = build_portfolio_marts(lines, inventory)
        customer = marts['mart_customer_analytics']
        self.assertEqual(set(customer.currency_code), {'USD', 'EUR'})
        stock = marts['mart_inventory_snapshot']
        self.assertEqual(stock.available_quantity.tolist(), [16, 9])
        self.assertEqual(len(stock), 2)
        self.assertIn(pd.Timestamp('2026-12-19').date(), set(marts['dim_date'].date_key))

    def test_rejects_duplicate_order_lines_and_conflicting_dimensions(self):
        lines, inventory = sample_inputs()
        duplicate = pd.concat([lines, lines.iloc[[0]]], ignore_index=True)
        with self.assertRaisesRegex(ValueError, 'duplicate_order_line_id'):
            build_portfolio_marts(duplicate, inventory)
        conflict = pd.concat([lines, lines.iloc[[0]].assign(
            order_line_id='line-4', product_name='Other Name')],
                             ignore_index=True)
        with self.assertRaisesRegex(ValueError, 'conflicting_product_dimension'):
            build_portfolio_marts(conflict, inventory)

    def test_rejects_unsafe_currency_amount_and_timezone_values(self):
        lines, inventory = sample_inputs()
        with self.assertRaisesRegex(ValueError, 'unsupported_order_currency'):
            build_portfolio_marts(lines.assign(currency_code='GBP'), inventory)
        with self.assertRaisesRegex(ValueError, 'invalid_order_line_amount'):
            build_portfolio_marts(lines.assign(discount_cents=9_999), inventory)
        with self.assertRaisesRegex(ValueError, 'order_time_must_include_timezone'):
            build_portfolio_marts(lines.assign(ordered_at='2026-12-20T10:00:00'), inventory)

    def test_rejects_invalid_or_duplicate_inventory_snapshot(self):
        lines, inventory = sample_inputs()
        with self.assertRaisesRegex(ValueError, 'reserved_inventory_exceeds_on_hand'):
            build_portfolio_marts(lines, inventory.assign(reserved_quantity=99))
        duplicate = pd.concat([inventory, inventory.iloc[[0]]], ignore_index=True)
        with self.assertRaisesRegex(ValueError, 'duplicate_inventory_snapshot_grain'):
            build_portfolio_marts(lines, duplicate)

    def test_rejects_bigint_overflow_before_pandas_group_sum(self):
        lines, inventory = sample_inputs()
        for index in (0, 1):
            lines.loc[index, 'quantity'] = 1
            lines.loc[index, 'unit_price_cents'] = 2**63 - 1
            lines.loc[index, 'discount_cents'] = 0
            lines.loc[index, 'currency_code'] = 'USD'
            lines.loc[index, 'status'] = 'paid'
            lines.loc[index, 'ordered_at'] = '2026-12-21T10:00:00Z'
        with self.assertRaisesRegex(ValueError, 'portfolio_mart_aggregate_overflow'):
            build_portfolio_marts(lines, inventory)

        lines, inventory = sample_inputs()
        for index in (0, 2):
            lines.loc[index, 'quantity'] = 1
            lines.loc[index, 'unit_price_cents'] = 2**63 - 1
            lines.loc[index, 'discount_cents'] = 0
        with self.assertRaisesRegex(ValueError, 'portfolio_mart_aggregate_overflow'):
            build_portfolio_marts(lines, inventory)

    def test_all_cancelled_lines_have_zero_paid_metrics(self):
        lines, inventory = sample_inputs()
        marts = build_portfolio_marts(lines.assign(status='cancelled'), inventory)
        sales = marts['mart_sales_performance']
        customer = marts['mart_customer_analytics']
        self.assertEqual(int(sales[['paid_units', 'revenue_cents', 'paid_orders']].sum().sum()), 0)
        self.assertEqual(int(customer[['paid_orders', 'paid_lines', 'paid_revenue_cents']].sum().sum()), 0)
        self.assertGreater(int(marts['mart_demand_daily'].ordered_units.sum()), 0)


if __name__ == '__main__':
    unittest.main()
