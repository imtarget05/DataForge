# ML lifecycle CI contract

The `ml-lifecycle` job installs `requirements-ml.txt` in a separate Python 3.12
job, runs `pip check` and focused model/API tests, then runs both synthetic
candidate promotion and rollback E2Es. It now also runs
`scripts.e2e_forecast_retraining`, which checks equal and worse candidate
manifest metrics through direct and authenticated in-process promotion paths.

Local workflow-definition checks:

- `/opt/homebrew/Cellar/yamllint/1.38.0/libexec/bin/python -m unittest
  tests.test_ci_workflow_contract -v`: **4/4 passed**.
- `actionlint .github/workflows/ci.yml`: passed.
- `yamllint .github/workflows/ci.yml`: passed.
- `git diff --check`: passed.

These checks validate the workflow definition and its local contract only.
The hosted job and candidate E2E were later verified in runs
[`51912257486`](https://github.com/imtarget05/DataForge/actions/runs/51912257486)
and [`51913274440`](https://github.com/imtarget05/DataForge/actions/runs/51913274440).
The second run includes the training-level underperforming fixture. The
current local interpreter used for the original check still lacks `mlflow`;
this local limitation is separate from the recorded hosted evidence.

## Local workflow recheck, 26 Dec 2026

Using the tools already present on the host, `actionlint
.github/workflows/ci.yml` and `yamllint .github/workflows/ci.yml` both exited 0.
`/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_ci_workflow_contract -q` passed 4/4. No workflow was changed and no
hosted job was triggered by this recheck.

`MLFLOW_DISABLE_AGENT_HINT=1 /private/tmp/dataforge-mlflow3-review/bin/python
-m unittest discover -s tests -v` was also attempted in that ML-only
environment. It exited nonzero after 269 tests: 20 failures and 17 errors.
The environment lacks the repository's `mage_ai`, `kafka`, `sqlglot`,
`jsonschema` and `packageurl` dependencies; lineage parser checks in particular
cannot produce their expected attribution without `sqlglot`. This result does
not establish a full-suite pass or isolate every failure as a code defect. No
package was installed, and the complete project Python environment remains
unavailable in this checkout.

Hosted [run 51912257486](https://github.com/imtarget05/DataForge/actions/runs/51912257486) for commit `d990e82` completed with `ml-lifecycle` **success**, including the candidate quality-gate E2E. The full workflow remains **failure** at the enforced dependency audit in `python`: Mage requirements 266 findings across 12 packages, dbt zero, and isolated ML requirements one finding. This confirms the new workflow step on GitHub; it does not close the dependency gate or prove production retraining.
