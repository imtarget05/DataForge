"""Write an offline point-in-time feature snapshot CSV from canonical CDC state."""
from __future__ import annotations

import argparse
import csv
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from booking_feature_dataset import FEATURE_COLUMNS, load_feature_dataset


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--as-of', help='Timezone-aware ISO-8601 cutoff; defaults to current UTC time')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    as_of = datetime.fromisoformat(args.as_of.replace('Z', '+00:00')) if args.as_of else datetime.now(timezone.utc)
    if as_of.tzinfo is None:
        parser.error('--as-of must include a timezone')
    dataset = load_feature_dataset(os.environ.get('DATAFORGE_DATABASE_URL', ''), as_of)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    columns = ['booking_id', 'snapshot_as_of', 'feature_version', *FEATURE_COLUMNS]
    with args.output.open('w', newline='') as output:
        writer = csv.DictWriter(output, fieldnames=columns)
        writer.writeheader()
        writer.writerows(dataset)
    print(f'rows={len(dataset)} feature_version=booking-history-v1 output={args.output}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
