"""Classify tracked DataForge blobs against a pinned Mage source checkout.

Run with --mage-checkout pointing at the official Mage 0.9.81 tag. Git blob
IDs identify byte-identical files even when Mage's template has a different
path in the generated project. This is file provenance, not an authorship audit.
"""

import argparse
import json
import subprocess
from collections import defaultdict
from pathlib import Path


MAGE_COMMIT = "06ace39fc2db6726a02bb09b342042f30e05a559"
EMPTY_BLOB = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"


def tracked_blobs(root: Path, commit: str) -> tuple[dict[str, str], dict[str, list[str]]]:
    rows = subprocess.check_output(["git", "-C", str(root), "ls-tree", "-r", "-z", commit])
    by_path = {}
    by_blob = defaultdict(list)
    for row in rows.split(b"\0"):
        if not row:
            continue
        metadata, raw_path = row.split(b"\t", 1)
        blob = metadata.split()[2].decode("ascii")
        path = raw_path.decode("utf-8")
        by_path[path] = blob
        by_blob[blob].append(path)
    return by_path, by_blob


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mage-checkout", type=Path, required=True)
    parser.add_argument("--project-commit", default="HEAD")
    args = parser.parse_args()
    mage = args.mage_checkout.resolve()
    commit = subprocess.check_output(["git", "-C", str(mage), "rev-parse", "HEAD"], text=True).strip()
    if commit != MAGE_COMMIT:
        parser.error(f"Mage checkout must be {MAGE_COMMIT}; found {commit}")

    project = Path(__file__).resolve().parents[1]
    project_commit = subprocess.check_output(
        ["git", "-C", str(project), "rev-parse", "--verify", f"{args.project_commit}^{{commit}}"],
        text=True).strip()
    ours, _ = tracked_blobs(project, project_commit)
    upstream, upstream_by_blob = tracked_blobs(mage, MAGE_COMMIT)
    common_paths = sorted(set(ours) & set(upstream))
    exact = []
    empty_matches = []
    for path, blob in sorted(ours.items()):
        if blob in upstream_by_blob:
            if blob == EMPTY_BLOB:
                empty_matches.append(path)
                continue
            exact.append({"project_path": path, "mage_paths": sorted(upstream_by_blob[blob]), "git_blob": blob})
    report = {
        "mage_repository": "https://github.com/mage-ai/mage-ai",
        "mage_tag": "0.9.81",
        "mage_commit": MAGE_COMMIT,
        "project_commit": project_commit,
        "counts": {
            "project_paths": len(ours),
            "mage_paths": len(upstream),
            "same_path": len(common_paths),
            "same_path_identical": sum(ours[p] == upstream[p] for p in common_paths),
            "exact_blob_matches": len(exact),
            "empty_blob_matches": len(empty_matches),
        },
        "same_path_differences": [p for p in common_paths if ours[p] != upstream[p]],
        "exact_blob_matches": exact,
        "empty_blob_matches": empty_matches,
    }
    print(json.dumps(report, indent=2, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
