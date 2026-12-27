# DATA-23 · Local forecast lifecycle

Run `.venv/bin/python -m scripts.e2e_forecast_rollback` from the repository root. Uses a synthetic daily series, disposable MLflow registry and monitoring database, and in-process WSGI requests.

- The first run logged the dataset digest and a chronological 156/40 split. Changing holdout revenue preserved all training features and the first holdout row's inputs. Later forecasts use already observed lagged values. This is one-day-ahead evaluation. Seasonal naive WAPE was 2.924% and linear regression WAPE was 0.411%.
- For both versions the promotion endpoint denied analytics credentials (401), an injected approver field (422), a changed report digest (409) and a stale alias (409). Admin requests returned 200. Predictions matched the expected run and version before and after promotion.
- Corrupting the local manifest run ID caused readiness and prediction to return 503. Unauthenticated rollback returned 401. Authorized rollback from v2 to v1 recorded an audit entry, cleared one monitoring window and restored successful prediction with the original run ID.

Both versions were trained on the same fixture. The configured local operator is synthetic. This does not establish production identity, a negative quality-gate deployment test, real traffic, cross-process serving or Kubernetes rollback.

## Negative promotion-path follow-up

The in-process E2E now also injects a pending candidate manifest tied with the
seasonal-naive baseline and one with WAPE 0.01 above it. Each case goes through
the promotion function and authenticated WSGI promotion route; the expected
result is a blocked metric gate, HTTP 422, unchanged champion alias, and no
serving manifest or promotion audit file. The original better candidate is
then restored for the existing positive approval path. Both cases reuse the
better candidate's model artifact and change only the synthetic manifest
metric, so they exercise the promotion guard rather than training a genuinely
underperforming model.

The added path is not runnable in the current local interpreter:
`python3.12 -m scripts.e2e_forecast_retraining` stops at import because `mlflow`
is unavailable, and the focused local test command cannot import `pandas` and
`psycopg2`. No dependencies were installed locally. Hosted evidence is now
available in [DataForge CI run 51912257486](https://github.com/imtarget05/DataForge/actions/runs/51912257486)
for commit `d990e82`. Its `ml-lifecycle` job passed; the E2E output reports
`blocked_metric_gate` through both direct and HTTP paths for both test cases,
HTTP 422, unchanged champion, and absent serving manifest and promotion audit.
The positive approval path then promoted the better candidate and recorded one
audit event. This verifies the synthetic manifest-gate path on hosted Python
3.12, not training on genuinely underperforming data or production deployment.
The overall workflow remains failed at the enforced dependency audit; see the
[ML lifecycle CI contract](ci-ml-lifecycle-contract.md).

The updated E2E adds a separate training-level case using 210
synthetic days with a step decline from 1,000 to 500 cents. It expects the
trainer to reject the evaluated candidate before registry versions or
candidate artifacts change. A NumPy least-squares fixture-design check
estimated candidate WAPE 0.184451 versus seasonal-naive WAPE 0.125. The full
`MLFLOW_DISABLE_AGENT_HINT=1 /private/tmp/dataforge-mlflow3-review/bin/python
-m scripts.e2e_forecast_retraining` command then exited 0 in the isolated
Python 3.12 ML environment. It reported `underperforming_training_rejected`,
`underperforming_registry_unchanged` and `underperforming_outputs_absent` all
true. The new branch was not part of hosted run 51912257486. It was
subsequently verified by hosted run 51913274440, whose `ml-lifecycle` job
passed this training-level case. This remains a synthetic training fixture.

## MLflow 3.18.2 compatibility, 26 Dec 2026

A fresh isolated Python 3.12 ML environment passed `pip check`, 32 focused tests and the synthetic end-to-end forecast rollback drill with the updated `requirements-ml.txt`. The drill verified approved version 1, approved version 2, rejected digest and restoration of version 1. This does not verify the Mage scheduler or the full core dependency set. Hosted CI and audit results for the changed pin must be checked separately.

Hosted verification for code commit `c1bf416` is [DataForge CI run 51911452277](https://github.com/imtarget05/DataForge/actions/runs/51911452277). The independent `ml-lifecycle` job passed 32 focused tests and candidate promotion/rollback on Python 3.12. The core job completed 393 unit tests but remains red at the security audit. The uploaded `pip-audit-requirements-ml.json` has one finding, Pillow 13.0.0. The core Mage requirements still have 266 findings across 12 packages; dbt has zero. The ML environment was evaluated separately. No representative production labels or production cluster rollout are implied.

Hosted [run 51913274440](https://github.com/imtarget05/DataForge/actions/runs/51913274440) for commit `a07a9cd` completed with `ml-lifecycle` success. The `Candidate-only promotion quality gate` step passed with the training-level underperforming fixture as well as the existing manifest and approval checks. The overall workflow failed at the enforced `Record dependency security audit` step in the separate `python` job. This hosted run does not close supply-chain, real-label or production-serving gates.

## Artifact restore contract and synthetic E2E recheck, 26 Dec 2026

`/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_artifact_restore_contract -q` passed **12/12**. A synthetic temporary
root exercised the full archive/SQLite backup/restore path. Verification
compares file checksums, SQLite table counts and schema/row dump hashes;
same-count content corruption and a source change during the drill both fail
closed. File drift, added and removed SQLite source paths, snapshot symlinks
and an empty snapshot root are rejected. The source fixture remained unchanged on the
successful path. No existing artifact store,
MLflow database, or monitoring database was read or restored; actual
backup/restore acceptance is not established by this synthetic E2E.

## Current isolated rollback rerun, 27 Dec 2026

`env -u DATAFORGE_DATABASE_URL -u MLFLOW_TRACKING_URI
PYTHONPATH=/private/tmp/tanpublic.2YCFO83w/DataForge:/private/tmp/dataforge-test-bootstrap
MLFLOW_DISABLE_AGENT_HINT=1
/private/tmp/dataforge-demand-serving-venv/bin/python
scripts/e2e_forecast_rollback.py` exited 0. In temporary local MLflow and
monitoring state, it promoted two synthetic candidates, rejected an invalid
digest and unauthorized rollback, detected a broken manifest, then rolled back
from version 2 to version 1. The output reported ready/prediction recovery,
`rollback_audit_status=recorded` and `result=PASS`. It did not start an HTTP
server or contact a warehouse, broker, hosted registry or production cluster.
