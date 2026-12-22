"""Explicitly approve and promote a gated DataForge forecast candidate."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from retraining import PromotionCommitError, promote_candidate  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--approved-by")
    parser.add_argument(
        "--expected-current-alias", required=True,
        help="Observed champion version, or 'none' when no champion alias exists",
    )
    arguments = parser.parse_args()
    expected_alias = (None if arguments.expected_current_alias == "none"
                      else arguments.expected_current_alias)
    try:
        result = promote_candidate(arguments.candidate, arguments.approved_by, expected_alias)
    except PromotionCommitError as error:
        print(json.dumps({"status": error.outcome,
                          "reason": str(error),
                          "compensation_failures": list(error.compensation_failures)},
                         sort_keys=True))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] in {"promoted", "awaiting_approval"} else 2


if __name__ == "__main__":
    raise SystemExit(main())
