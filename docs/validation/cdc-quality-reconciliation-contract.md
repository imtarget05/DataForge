# CDC quality reconciliation contract

## Local synthetic evidence, 26 Dec 2026

The source-to-canonical check now reconciles both identity directions. It
reports source events missing from or differing in the canonical state and
also reports active canonical events whose IDs are absent from the source
snapshot. Deleted canonical tombstones remain allowed because they can
represent source deletes. The regression case keeps source and canonical row
counts and currency totals equal while replacing one source event with an
unrelated active canonical event; it must report both identity mismatches.

The in-process tests use synthetic tuples and mocked database connections:

```sh
PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages \
MLFLOW_DISABLE_AGENT_HINT=1 \
/private/tmp/dataforge-mlflow3-review/bin/python -m unittest \
  tests.test_cdc_quality_gate -v
```

Result: **15/15 passed**. The curated local contract suite also passed
**232/232** with the previously documented command in
[`ci-ml-lifecycle-contract.md`](ci-ml-lifecycle-contract.md). The first run
of that suite exposed a stale checkout-count assertion in
`tests.test_ci_workflow_contract`: the current workflow has three checkout
steps, and the contract only needs to require that every checkout disables
credential persistence. The assertion now checks that at least one checkout
exists and verifies the setting across all of them.

This evidence is unit-level only. It does not connect to PostgreSQL or Kafka,
and does not establish a live CDC run, complete source snapshot consistency,
schema-evolution behavior, or production recovery guarantees.

## Full unit discovery environment limit, 26 Dec 2026

`PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages
MLFLOW_DISABLE_AGENT_HINT=1
/private/tmp/dataforge-mlflow3-review/bin/python -m unittest discover -s
tests -q` ran 288 tests but ended with **20 failures and 13 import errors**.
The selected ML review environment and the available core/security review
environments do not have importable `mage_ai` or `sqlglot`; failures include
lineage tests that require SQL parsing, and errors include modules that import
Mage decorators or SQLGlot at module load. No dependency was installed. The
curated 232-test suite above remains green; complete local discovery is
blocked until a compatible existing Mage/SQLGlot environment is available.
