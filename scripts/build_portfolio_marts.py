"""Build the documented synthetic order-line marts to a local output folder."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from portfolio_marts import build_portfolio_marts


DEFAULT_ORDER_LINES = ROOT / 'fixtures/portfolio_order_lines.csv'
DEFAULT_INVENTORY = ROOT / 'fixtures/portfolio_inventory_snapshots.csv'
IDENTIFIER_COLUMNS = {
    'order_id': 'string', 'order_line_id': 'string', 'product_id': 'string',
    'product_name': 'string', 'product_category': 'string', 'customer_id': 'string',
    'customer_segment': 'string', 'customer_region': 'string', 'warehouse_id': 'string',
    'currency_code': 'string', 'status': 'string',
}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--orders', type=Path, default=DEFAULT_ORDER_LINES)
    parser.add_argument('--inventory', type=Path, default=DEFAULT_INVENTORY)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args(argv)

    order_lines = pd.read_csv(args.orders, dtype=IDENTIFIER_COLUMNS)
    inventory = pd.read_csv(args.inventory, dtype={
        'product_id': 'string', 'warehouse_id': 'string',
    })
    marts = build_portfolio_marts(order_lines, inventory)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    row_counts = {}
    for name, frame in marts.items():
        frame.to_csv(args.output_dir / f'{name}.csv', index=False)
        row_counts[name] = len(frame)
    print(json.dumps({
        'result': 'PASS', 'source': 'synthetic_portfolio_fixture',
        'output_tables': row_counts,
    }, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
