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

These checks validate the workflow definition and its local contract only. The
hosted job was not triggered, and the new candidate quality-gate E2E was not run
in the current local interpreter because `mlflow` is unavailable there. No
dependency was installed, and no push or remote CI action was made.
