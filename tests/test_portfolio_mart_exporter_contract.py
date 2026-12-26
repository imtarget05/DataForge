"""Mock-only contract checks for publishing immutable portfolio mart snapshots."""
from __future__ import annotations

import os
import unittest
from unittest.mock import MagicMock, patch

from data_exporters.export_portfolio_marts import (
    SCHEMA, TABLES, batch_id, export_portfolio_marts,
)
from portfolio_marts import build_portfolio_marts
from tests.test_portfolio_marts import sample_inputs


def sample_marts():
    lines, inventory = sample_inputs()
    return build_portfolio_marts(lines, inventory)


class PortfolioMartExporterContractTests(unittest.TestCase):
    def test_batch_identity_is_stable_and_sensitive_to_mart_content(self):
        marts = sample_marts()
        reordered = {name: frame.copy() for name, frame in marts.items()}
        reordered['fact_sales_order_line'] = reordered['fact_sales_order_line'].iloc[::-1].reset_index(drop=True)
        # Source row order is canonicalized by the builder before export.
        rebuilt = build_portfolio_marts(
            sample_inputs()[0].iloc[::-1].reset_index(drop=True), sample_inputs()[1])
        self.assertEqual(batch_id(marts), batch_id(rebuilt))
        self.assertNotEqual(batch_id(marts), batch_id({
            **marts,
            'mart_demand_daily': marts['mart_demand_daily'].assign(
                ordered_units=lambda frame: frame.ordered_units + 1),
        }))
        self.assertEqual(batch_id(marts), batch_id(reordered))

    def test_publisher_creates_namespaced_versioned_star_tables_and_views(self):
        marts = sample_marts()
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        cursor.fetchone.side_effect = [(len(marts[name]),) for name in TABLES]
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused'}), \
                patch('psycopg2.connect', return_value=connection) as connect, \
                patch('psycopg2.extras.execute_values') as execute_values:
            export_portfolio_marts(marts)

        connect.assert_called_once_with('postgresql://synthetic-unused')
        connection.close.assert_called_once_with()
        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertTrue(any(f'CREATE SCHEMA IF NOT EXISTS {SCHEMA}' in sql for sql in statements))
        for table in TABLES:
            with self.subTest(table=table):
                self.assertTrue(any(f'CREATE TABLE IF NOT EXISTS {SCHEMA}.{table}' in sql
                                    for sql in statements))
                self.assertTrue(any(f'CREATE OR REPLACE VIEW {SCHEMA}.current_{table}' in sql
                                    for sql in statements))
        self.assertTrue(any('REFERENCES dataforge_portfolio.dim_product' in sql
                            for sql in statements))
        self.assertEqual(execute_values.call_count, len(TABLES))
        self.assertTrue(all(call.args[2] for call in execute_values.call_args_list))
        self.assertEqual(execute_values.call_args_list[4].args[2][0][0], batch_id(marts))

    def test_duplicate_batch_digest_is_idempotent_and_skips_fact_writes(self):
        marts = sample_marts()
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 0
        cursor.fetchone.side_effect = [(len(marts[name]),) for name in TABLES]
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused'}), \
                patch('psycopg2.connect', return_value=connection), \
                patch('psycopg2.extras.execute_values') as execute_values:
            export_portfolio_marts(marts)
        execute_values.assert_not_called()
        connection.close.assert_called_once_with()

    def test_publication_rejects_incomplete_snapshot_counts(self):
        marts = sample_marts()
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.rowcount = 1
        cursor.fetchone.side_effect = [(0,)]
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused'}), \
                patch('psycopg2.connect', return_value=connection), \
                patch('psycopg2.extras.execute_values'), \
                self.assertRaisesRegex(RuntimeError, 'publication_count_mismatch'):
            export_portfolio_marts(marts)

    def test_missing_database_configuration_fails_before_connection(self):
        with patch.dict(os.environ, {}, clear=True), \
                patch('psycopg2.connect') as connect, \
                self.assertRaisesRegex(RuntimeError, 'DATAFORGE_DATABASE_URL'):
            export_portfolio_marts(sample_marts())
        connect.assert_not_called()


if __name__ == '__main__':
    unittest.main()
