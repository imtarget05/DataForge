"""Load inventory snapshots for the portfolio mart pipeline."""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

ROOT = Path(__file__).resolve().parents[1] if '__file__' in globals() else Path.cwd().resolve()
DEFAULT_INPUT = ROOT / 'fixtures/portfolio_inventory_snapshots.csv'


def _input_path() -> Path:
    configured = os.getenv('DATAFORGE_PORTFOLIO_INVENTORY_PATH')
    selected = Path(configured).expanduser() if configured else DEFAULT_INPUT
    if not selected.is_absolute():
        selected = ROOT / selected
    if selected.suffix.lower() != '.csv':
        raise ValueError('portfolio_inventory_must_be_csv')
    if not selected.is_file():
        raise ValueError('portfolio_inventory_file_not_found')
    return selected


@data_loader
def load_portfolio_inventory_snapshots(**kwargs) -> pd.DataFrame:
    del kwargs
    return pd.read_csv(_input_path(), dtype={
        'product_id': 'string', 'warehouse_id': 'string',
    })


@test
def test_output(df: pd.DataFrame) -> None:
    required = {
        'snapshot_date', 'product_id', 'warehouse_id',
        'on_hand_quantity', 'reserved_quantity',
    }
    assert not df.empty
    assert required <= set(df.columns)
