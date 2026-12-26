"""In-process dbt mart reconciliation contracts on deterministic synthetic rows."""
from __future__ import annotations

import sqlite3
import unittest
from contextlib import closing
from datetime import date
from pathlib import Path
import re

import pandas as pd
import yaml

from portfolio_marts import build_portfolio_marts
from tests.test_portfolio_marts import sample_inputs


ROOT = Path(__file__).resolve().parents[1]
E2E_SOURCE_TABLES = {
    'current_dim_date',
    'current_fact_sales_order_line',
    'current_mart_sales_performance',
    'current_mart_customer_analytics',
    'current_mart_demand_daily',
}
CONTRACTS = {
    'portfolio_sales_reconciles_to_fact.sql': {
        'current_fact_sales_order_line': 'current_fact_sales_order_line',
        'current_mart_sales_performance': 'current_mart_sales_performance',
        'mutation': ('current_mart_sales_performance', 'revenue_cents'),
    },
    'portfolio_customer_reconciles_to_fact.sql': {
        'current_fact_sales_order_line': 'current_fact_sales_order_line',
        'current_mart_customer_analytics': 'current_mart_customer_analytics',
        'mutation': ('current_mart_customer_analytics', 'paid_revenue_cents'),
    },
    'portfolio_demand_reconciles_to_sales.sql': {
        'current_dim_date': 'current_dim_date',
        'current_mart_sales_performance': 'current_mart_sales_performance',
        'current_mart_demand_daily': 'current_mart_demand_daily',
        'mutation': ('current_mart_demand_daily', 'ordered_units'),
    },
}


def _sqlite_value(value):
    if isinstance(value, date):
        return value.isoformat()
    if hasattr(value, 'item'):
        return value.item()
    return value


def _insert_frame(connection: sqlite3.Connection, name: str, frame: pd.DataFrame) -> None:
    definitions = []
    for column, dtype in frame.dtypes.items():
        sql_type = 'INTEGER' if pd.api.types.is_integer_dtype(dtype) else 'TEXT'
        definitions.append(f'"{column}" {sql_type}')
    connection.execute(f'CREATE TABLE "{name}" ({", ".join(definitions)})')
    columns = list(frame.columns)
    placeholders = ','.join('?' for _ in columns)
    records = [tuple(_sqlite_value(value) for value in row)
               for row in frame.itertuples(index=False, name=None)]
    connection.executemany(
        f'INSERT INTO "{name}" VALUES ({placeholders})', records)


def _sample_marts_with_zero_demand_day():
    lines, inventory = sample_inputs()
    later_order = lines.iloc[[0]].copy()
    later_order['order_id'] = 'order-4'
    later_order['order_line_id'] = 'line-4'
    later_order['ordered_at'] = '2026-12-23T12:00:00Z'
    lines = pd.concat([lines, later_order], ignore_index=True)
    return build_portfolio_marts(lines, inventory)


def _render_test(filename: str) -> str:
    template = (ROOT / 'dbt/tests' / filename).read_text()
    for table_name in sorted(E2E_SOURCE_TABLES):
        template = template.replace(
            "{{ source('portfolio', '" + table_name + "') }}", table_name)
    if '{{' in template or '}}' in template:
        raise AssertionError(f'portfolio_dbt_unresolved_source: {filename}')
    return re.sub(r'::bigint\b', '', template, flags=re.IGNORECASE)


class PortfolioDbtContractTests(unittest.TestCase):
    def test_portfolio_source_declares_owned_grains_in_namespaced_schema(self):
        sources = yaml.safe_load((ROOT / 'dbt/models/sources.yml').read_text())['sources']
        portfolio = next(source for source in sources if source['name'] == 'portfolio')
        self.assertEqual(portfolio['schema'], 'dataforge_portfolio')
        tables = {table['name']: table for table in portfolio['tables']}
        self.assertEqual(set(tables), {
            'current_dim_date',
            'current_fact_sales_order_line', 'current_mart_sales_performance',
            'current_mart_customer_analytics', 'current_mart_demand_daily',
            'current_mart_inventory_snapshot',
        })
        self.assertEqual(tables['current_fact_sales_order_line']['meta']['grain'], 'order_line_id')
        self.assertEqual(tables['current_mart_demand_daily']['meta']['grain'],
                         'date_key,product_key')

    def test_sql_sources_are_resolved_by_the_isolated_postgres_harness(self):
        harness = (ROOT / 'scripts/e2e_portfolio_marts_ci.py').read_text()
        for filename in CONTRACTS:
            sql = (ROOT / 'dbt/tests' / filename).read_text()
            source_names = re.findall(r"source\('portfolio', '([^']+)'\)", sql)
            self.assertTrue(source_names, filename)
            for name in source_names:
                with self.subTest(test=filename, source=name):
                    self.assertIn(f"'{name}'", harness)
                    self.assertIn(name, E2E_SOURCE_TABLES)

    def test_all_portfolio_reconciliations_pass_on_synthetic_builder_output(self):
        marts = _sample_marts_with_zero_demand_day()
        with closing(sqlite3.connect(':memory:')) as connection:
            for name in ('dim_date', 'fact_sales_order_line', 'mart_sales_performance',
                         'mart_customer_analytics', 'mart_demand_daily'):
                table_name = ('current_fact_sales_order_line' if name == 'fact_sales_order_line'
                              else 'current_' + name)
                _insert_frame(connection, table_name, marts[name])
            for filename in CONTRACTS:
                with self.subTest(contract=filename):
                    self.assertEqual(connection.execute(_render_test(filename)).fetchall(), [])

    def test_each_portfolio_reconciliation_fails_when_its_mart_is_corrupted(self):
        marts = _sample_marts_with_zero_demand_day()
        for filename, contract in CONTRACTS.items():
            with self.subTest(contract=filename), closing(sqlite3.connect(':memory:')) as connection:
                for name in ('dim_date', 'fact_sales_order_line', 'mart_sales_performance',
                             'mart_customer_analytics', 'mart_demand_daily'):
                    table_name = ('current_fact_sales_order_line' if name == 'fact_sales_order_line'
                                  else 'current_' + name)
                    _insert_frame(connection, table_name, marts[name])
                table, column = contract['mutation']
                connection.execute(
                    f'UPDATE "{table}" SET "{column}" = "{column}" + 1 '
                    'WHERE rowid = (SELECT min(rowid) FROM "' + table + '")')
                failures = connection.execute(_render_test(filename)).fetchall()
                self.assertTrue(failures)

    def test_demand_reconciliation_detects_missing_zero_day(self):
        marts = _sample_marts_with_zero_demand_day()
        with closing(sqlite3.connect(':memory:')) as connection:
            for name in ('dim_date', 'mart_sales_performance', 'mart_demand_daily'):
                _insert_frame(connection, 'current_' + name, marts[name])
            contract = _render_test('portfolio_demand_reconciles_to_sales.sql')
            self.assertEqual(connection.execute(contract).fetchall(), [])
            connection.execute(
                'DELETE FROM current_mart_demand_daily WHERE ordered_units=0')
            self.assertTrue(connection.execute(contract).fetchall())


if __name__ == '__main__':
    unittest.main()
