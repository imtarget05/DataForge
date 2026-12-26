"""Load the declared order-line CSV input for the portfolio mart pipeline."""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

ROOT = Path(__file__).resolve().parents[1] if '__file__' in globals() else Path.cwd().resolve()
DEFAULT_INPUT = ROOT / 'fixtures/portfolio_order_lines.csv'
IDENTIFIER_COLUMNS = {
    'order_id': 'string', 'order_line_id': 'string', 'product_id': 'string',
    'product_name': 'string', 'product_category': 'string', 'customer_id': 'string',
    'customer_segment': 'string', 'customer_region': 'string', 'warehouse_id': 'string',
    'currency_code': 'string', 'status': 'string',
}


def _input_path() -> Path:
    configured = os.getenv('DATAFORGE_PORTFOLIO_ORDER_LINES_PATH')
    selected = Path(configured).expanduser() if configured else DEFAULT_INPUT
    if not selected.is_absolute():
        selected = ROOT / selected
    if selected.suffix.lower() != '.csv':
        raise ValueError('portfolio_order_lines_must_be_csv')
    if not selected.is_file():
        raise ValueError('portfolio_order_lines_file_not_found')
    return selected


@data_loader
def load_portfolio_order_lines(**kwargs) -> pd.DataFrame:
    del kwargs
    return pd.read_csv(_input_path(), dtype=IDENTIFIER_COLUMNS)


@test
def test_output(df: pd.DataFrame) -> None:
    required = {
        'order_id', 'order_line_id', 'product_id', 'customer_id', 'warehouse_id',
        'ordered_at', 'quantity', 'unit_price_cents', 'discount_cents',
        'currency_code', 'status',
    }
    assert not df.empty
    assert required <= set(df.columns)
