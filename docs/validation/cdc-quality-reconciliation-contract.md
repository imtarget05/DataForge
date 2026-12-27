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
**239/239** with the previously documented command in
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
curated 239-test suite above remains green; complete local discovery is
blocked until a compatible existing Mage/SQLGlot environment is available.

To expand the checks without installing packages, the host Python 3.15.3
environment ran the modules whose dependencies were already present:

```sh
MLFLOW_DISABLE_AGENT_HINT=1 python3 -m unittest \
  tests.test_fastapi_gold tests.test_sbom_purl_enrichment \
  tests.test_forecast_inference_handler -q
```

Result: **19/19 passed**. These tests use in-process FastAPI test clients,
temporary local files and synthetic manifests; no service was started. A
separate attempt to import `tests.test_quality_and_aggregation` in that same
interpreter stopped at the missing Mage decorators. The available Python 3.15
environment is extra local evidence, not a substitute for the declared
project runtime or CI environment.

## CDC JSON nesting boundary, 26 Dec 2026

Hosted GitHub Actions run `51936584385` at `679b9f6` completed with **416/416**
Python unit tests passing, including the new nesting test. The Gold publication
and bounded/full/delete/delete-retry Mage CLI checks passed against isolated
PostgreSQL; ML lifecycle and public browser jobs also passed. The overall run
failed at the strict dependency audit: 266 known vulnerabilities in 12 packages
from the pinned Mage dependency chain. This remains an open supply-chain gate.

`_deserialize_json` now rejects JSON nesting beyond 256 levels before calling
the standard decoder. The scanner ignores brackets inside quoted strings and
honors escapes. This keeps deeply nested payloads on the existing malformed
JSON quarantine path across Python versions whose JSON decoders have different
recursion limits; the raw bytes remain represented by the existing base64
marker and are not printed by the test.

The complete `tests.test_quality_and_aggregation` module passed **42/42** on
the host Python 3.15.3 interpreter with only the Mage decorator and Kafka
import boundaries stubbed in memory. Tests use synthetic records and mocked
database/consumer calls; no broker, database or Mage runtime was started. The
nesting boundary itself also passed four direct synthetic assertions under the
available Python 3.12 ML environment. The curated Python 3.12 contract suite
passed **239/239** after the change. These checks do not prove real Kafka or
Mage behavior.

## Quarantine/raw coordinate integrity, 26 Dec 2026

The warehouse quality gate now counts quarantine coordinates absent from
`raw_cdc_events` in its read-only repeatable-read snapshot and fails with
`orphan_quarantine_coordinate` if any exist. The focused contract suite passed
**16/16** using the local Python 3.12 environment. A read-only execution
against the existing local PostgreSQL source and warehouse reported zero orphan
quarantine coordinates among 73 quarantine rows. Its overall result was
**FAIL**: the source held 19 active events while the sink held 35, with 20
missing or mismatched source identities and a currency-grain mismatch. Those
pre-existing mutable local fixtures cannot be used as a clean release gate;
the new integrity subcheck passes, while source/sink reconciliation remains
open for this dataset.

Hosted [DataForge run 51937276290](https://github.com/imtarget05/DataForge/actions/runs/51937276290)
at `f2790de` passed **417/417** Python unit tests, including the orphan-coordinate
contract test. Gold/Mage on isolated PostgreSQL, ML lifecycle, and browser
jobs passed. The Python job and overall workflow remain red because the strict
dependency audit reports 266 known vulnerabilities in 12 packages from the
pinned Mage chain. This does not close the supply-chain gate.

## Warehouse snapshot alignment, 26 Dec 2026

The gate previously opened one warehouse read-only `REPEATABLE READ` session
for counts and currency summaries, then reopened the warehouse to read the
canonical event rows after querying the source. CDC updates between these
sessions could make the gate compare different warehouse snapshots. It now
reads canonical rows in the same warehouse transaction as the counts and
quarantine summaries. The source database still has its own read-only
snapshot; no distributed snapshot or watermark alignment is claimed.

`python3 -m unittest tests.test_cdc_quality_gate -v` passed **15/15** with
two mocked database sessions, confirming warehouse metrics and canonical
rows are read through one connection. The hosted CI rerun below verifies this
on the pinned project dependency set.

The hosted [DataForge CI run 51930911568](https://github.com/imtarget05/DataForge/actions/runs/51930911568)
at `d5d9bd0` passed **415/415** unit tests, the browser and ML jobs, and the
isolated PostgreSQL Gold/Mage fixture. The Python job and overall workflow
still failed at the strict dependency audit; this does not close G06.

An additional local drill created two disposable PostgreSQL databases on a
loopback native cluster, `source_fixture` and `warehouse_fixture`. A matching
one-event source and canonical state, plus an unmatched deleted tombstone,
returned `PASS`, reconciliation count 0 and exit 0. Changing the canonical
amount from 100 to 101 cents returned `FAIL`, reconciliation count 1 and
exit 1. Restoring 100 cents returned `PASS` and exit 0 again. The cluster
was stopped after the run. This tests real SQL, connection configuration and
the amount comparison on synthetic tables; it does not prove a distributed
snapshot across the two databases, live Debezium replay or production quality.

## Current in-process rerun, 26 Dec 2026

`PYTHONPATH=/private/tmp/dataforge-test-bootstrap:/opt/homebrew/lib/python3.15/site-packages MLFLOW_DISABLE_AGENT_HINT=1 python3 -m unittest tests.test_cdc_quality_gate -v` passed **16/16**. These unit tests mock both databases and cover reconciliation, currency, raw/quarantine coordinates, threshold handling and read-only snapshot setup. No source or warehouse database was queried in this rerun; the live quality gate remains unverified against a clean, aligned source/sink pair.

## Full local quality/aggregation unit rerun, 27 Dec 2026

`PYTHONPATH=/private/tmp/dataforge-test-bootstrap MLFLOW_DISABLE_AGENT_HINT=1
/private/tmp/dataforge-demand-serving-venv/bin/python -m unittest
tests.test_quality_and_aggregation -q` passed **45/45**. The suite uses
synthetic Kafka records and mocked PostgreSQL connections for event validation,
quarantine and CDC aggregation contracts. No broker or database service was
started; this remains unit evidence and does not replace source-to-sink
reconciliation against aligned live snapshots.
