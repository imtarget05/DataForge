"""Contract tests for the Mage graph that builds the synthetic marts."""
from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import yaml

from data_loaders.load_portfolio_inventory_snapshots import load_portfolio_inventory_snapshots
from data_loaders.load_portfolio_order_lines import load_portfolio_order_lines
from tests.test_portfolio_marts import sample_inputs
from transformers.build_portfolio_marts import build_portfolio_marts


ROOT = Path(__file__).resolve().parents[1]


class PortfolioMartPipelineContractTests(unittest.TestCase):
    def test_mage_exec_without_file_resolves_project_fixtures(self):
        for module_name, loader_name, expected_rows in (
                ('load_portfolio_order_lines', 'load_portfolio_order_lines', 6),
                ('load_portfolio_inventory_snapshots',
                 'load_portfolio_inventory_snapshots', 4)):
            source = ROOT / 'data_loaders' / f'{module_name}.py'
            namespace = {'__name__': 'mage_block', 'data_loader': lambda function: function,
                         'test': lambda function: function}
            with self.subTest(module_name=module_name), \
                    patch.dict(os.environ, {}, clear=True), \
                    patch('os.getcwd', return_value=str(ROOT)):
                exec(compile(source.read_text(), str(source), 'exec'), namespace)
                self.assertEqual(namespace['ROOT'], ROOT)
                self.assertEqual(len(namespace[loader_name]()), expected_rows)

    def test_default_loaders_read_only_checked_synthetic_csvs(self):
        with patch.dict(os.environ, {}, clear=True):
            lines = load_portfolio_order_lines()
            inventory = load_portfolio_inventory_snapshots()
        self.assertEqual(len(lines), 6)
        self.assertEqual(len(inventory), 4)
        self.assertTrue(lines.order_line_id.is_unique)
        self.assertTrue(lines.order_id.str.startswith('synthetic-').all())
        self.assertTrue(inventory.product_id.str.startswith('synthetic-').all())

    def test_loader_paths_are_explicit_local_csv_and_missing_input_fails_closed(self):
        lines, inventory = sample_inputs()
        with tempfile.TemporaryDirectory() as temporary:
            order_path = Path(temporary) / 'orders.csv'
            inventory_path = Path(temporary) / 'inventory.csv'
            lines.to_csv(order_path, index=False)
            inventory.to_csv(inventory_path, index=False)
            with patch.dict(os.environ, {
                    'DATAFORGE_PORTFOLIO_ORDER_LINES_PATH': str(order_path),
                    'DATAFORGE_PORTFOLIO_INVENTORY_PATH': str(inventory_path)}):
                self.assertEqual(len(load_portfolio_order_lines()), 3)
                self.assertEqual(len(load_portfolio_inventory_snapshots()), 2)
                with self.assertRaisesRegex(ValueError, 'portfolio_order_lines_file_not_found'):
                    with patch.dict(os.environ, {
                            'DATAFORGE_PORTFOLIO_ORDER_LINES_PATH': str(Path(temporary) / 'missing.csv')}):
                        load_portfolio_order_lines()

    def test_mage_transformer_returns_complete_star_and_mart_outputs(self):
        lines, inventory = sample_inputs()
        marts = build_portfolio_marts(lines, inventory)
        self.assertEqual(len(marts['fact_sales_order_line']), 3)
        self.assertEqual(len(marts['mart_demand_daily']), 2)
        self.assertEqual(len(marts['mart_inventory_snapshot']), 2)

    def test_pipeline_graph_connects_both_sources_through_one_transform_and_exporter(self):
        metadata = yaml.safe_load((ROOT / 'pipelines/portfolio_marts/metadata.yaml').read_text())
        blocks = {block['name']: block for block in metadata['blocks']}
        self.assertEqual(set(blocks), {
            'load_portfolio_order_lines', 'load_portfolio_inventory_snapshots',
            'build_portfolio_marts', 'export_portfolio_marts',
        })
        self.assertEqual(set(blocks['build_portfolio_marts']['upstream_blocks']), {
            'load_portfolio_order_lines', 'load_portfolio_inventory_snapshots',
        })
        self.assertEqual(blocks['export_portfolio_marts']['upstream_blocks'],
                         ['build_portfolio_marts'])
        self.assertEqual(blocks['export_portfolio_marts']['downstream_blocks'], [])


if __name__ == '__main__':
    unittest.main()
