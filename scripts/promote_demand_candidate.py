"""Offline operator command for an explicitly reviewed demand candidate."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from retraining import PromotionCommitError, promote_candidate
from train_demand_forecast import MODEL_NAME


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('candidate', type=Path)
    parser.add_argument('--approved-by', required=True)
    parser.add_argument('--expected-current-alias', required=True,
                        help="Observed champion version, or 'none' when absent")
    parser.add_argument('--acceptance-report-ref', required=True,
                        help='sha256: digest of the reviewed candidate JSON')
    args = parser.parse_args()
    try:
        candidate = json.loads(args.candidate.read_text())
    except (OSError, ValueError):
        parser.error('candidate must be a readable JSON file')
    if not isinstance(candidate, dict) or candidate.get('model_name') != MODEL_NAME:
        parser.error('candidate must be DataForgeDailyDemand')
    expected_alias = (None if args.expected_current_alias == 'none'
                      else args.expected_current_alias)
    try:
        result = promote_candidate(
            args.candidate, args.approved_by, expected_alias,
            acceptance_report_ref=args.acceptance_report_ref)
    except PromotionCommitError as error:
        print(json.dumps({'status': error.outcome,
                          'compensation_failures': list(error.compensation_failures)},
                         sort_keys=True))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0 if result['status'] == 'promoted' else 2


if __name__ == '__main__':
    raise SystemExit(main())
