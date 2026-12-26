"""Mage adapter for the deterministic synthetic portfolio mart builder."""
from __future__ import annotations

import pandas as pd

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

from portfolio_marts import build_portfolio_marts as _build_portfolio_marts


@transformer
def build_portfolio_marts(order_lines: pd.DataFrame,
                          inventory_snapshots: pd.DataFrame,
                          *args, **kwargs):
    del args, kwargs
    return _build_portfolio_marts(order_lines, inventory_snapshots)


@test
def test_output(marts: dict[str, pd.DataFrame]) -> None:
    required = {
        'dim_date', 'dim_product', 'dim_customer', 'dim_warehouse',
        'fact_sales_order_line', 'mart_sales_performance',
        'mart_customer_analytics', 'mart_demand_daily', 'mart_inventory_snapshot',
    }
    assert required == set(marts)
    for frame in marts.values():
        assert isinstance(frame, pd.DataFrame)
