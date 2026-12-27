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

The workflow's Python compile scope also passed locally:
`/private/tmp/dataforge-mlflow3-review/bin/python -m compileall -q
analytics_server.py booking_feature_dataset.py daily_forecast_features.py
retraining.py train_forecast.py train_fraud_model.py scripts data_exporters
data_loaders infra transformers tests` exited 0.

`MLFLOW_DISABLE_AGENT_HINT=1 /private/tmp/dataforge-mlflow3-review/bin/python
-m unittest discover -s tests -v` was also attempted in that ML-only
environment. It exited nonzero after 269 tests: 20 failures and 17 errors.
The environment lacks the repository's `mage_ai`, `kafka`, `sqlglot`,
`jsonschema` and `packageurl` dependencies; lineage parser checks in particular
cannot produce their expected attribution without `sqlglot`. Its installed
Starlette 1.11 also requires `httpx2` for `TestClient`, and `httpx2` is absent.
This result does not establish a full-suite pass or isolate every failure as a
code defect. No package was installed, and the complete project Python
environment remains unavailable in this checkout.

## Curated in-process unit subset, 26 Dec 2026

To verify the existing units that do not require Mage, SQLGlot, jsonschema or
packageurl, the available DataForge package paths were combined without
installing packages. This exact command passed **239/239** on the current
checkout:

```sh
PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages \
MLFLOW_DISABLE_AGENT_HINT=1 \
/private/tmp/dataforge-mlflow3-review/bin/python -m unittest \
  tests.test_analytics_request_validation \
  tests.test_artifact_restore_contract \
  tests.test_booking_feature_dataset \
  tests.test_booking_image \
  tests.test_cdc_quality_gate \
  tests.test_ci_workflow_contract \
  tests.test_daily_forecast_features \
  tests.test_dashboard_pagination \
  tests.test_dashboard_shell \
  tests.test_feature_contract \
  tests.test_forecast_benchmark_contract \
  tests.test_forecast_deployment \
  tests.test_forecast_inference_handler \
  tests.test_forecast_kind_guard \
  tests.test_forecast_monitoring \
  tests.test_forecast_release_export \
  tests.test_forecast_request_validation \
  tests.test_forecast_server_load \
  tests.test_fraud_history_requirement \
  tests.test_gold_ci_isolation \
  tests.test_kafka_synthetic_broker_restore_cleanup \
  tests.test_model_manifest_path \
  tests.test_model_promotion_api \
  tests.test_pipeline_run_migration \
  tests.test_spark_cdc_contract \
  tests.test_spark_cdc_run_contract -q
```

This validates the listed in-process/mock contracts in the available
environment only; it does not replace full discovery, live database/broker
checks, the exact weekly scheduler run, or production acceptance.

Hosted [run 51912257486](https://github.com/imtarget05/DataForge/actions/runs/51912257486) for commit `d990e82` completed with `ml-lifecycle` **success**, including the candidate quality-gate E2E. The full workflow remains **failure** at the enforced dependency audit in `python`: Mage requirements 266 findings across 12 packages, dbt zero, and isolated ML requirements one finding. This confirms the new workflow step on GitHub; it does not close the dependency gate or prove production retraining.

## Local G09/G06 recheck, 26 Dec 2026

`actionlint .github/workflows/ci.yml` and `yamllint -s
.github/workflows/ci.yml` exited 0. The available ML review environment's
`python -m pip check` reported no broken requirements. A live `pip-audit
--path /private/tmp/dataforge-mlflow3-review/lib/python3.12/site-packages
--format=json` query found one advisory: Pillow 13.0.0,
CVE-2026-137940/GHSA-rr9w-vmjp-9cg9, with no fix version listed by the
advisory feed. This path is the isolated ML review environment, not the
unavailable project `.venv` or the Mage core environment. The finding remains
open; no package was installed or changed. The workflow was not triggered,
and this local check does not establish hosted runner behavior.

The existing DataForge core verification environment was audited separately
with `/private/tmp/dataforge-security-env/bin/python -m pip_audit --path
/private/tmp/dataforge-full-venv/lib/python3.12/site-packages --format=json`.
It found **264 findings across 12 packages**; four findings have no fix
version in the advisory response. The report is outside the repository at
`/tmp/dataforge-pip-audit-core-current.json`. `pip check` for this environment
reported no broken requirements. This temporary core environment is not the
missing project `.venv`; no package was changed. G06 remains open.

The host Python 3.15.3 PURL-enrichment and CI-workflow contract tests passed
**16/16** using the already-installed `packageurl` module. `actionlint
.github/workflows/ci.yml` also exited 0. These local checks cover SBOM
identity enrichment and workflow structure, not dependency remediation or a
hosted run of the current workflow.

On the existing host Python 3.15.3 environment, the PURL enrichment and CI
workflow contract tests passed **16/16**. `actionlint .github/workflows/ci.yml`
also exited 0. These local checks validate SBOM transformation and workflow
structure; they do not remediate the pinned Mage advisories or replace the
hosted workflow result.

## dbt project metadata static recheck, 26 Dec 2026

`yamllint -s dbt/models/sources.yml dbt/models/lineage.yml
dbt/dbt_project.yml dbt/profiles.yml` now exits 0. The project and profile
YAML include explicit document starts. `tests.test_dbt_source_test_syntax`
could not import in the available temporary dbt environment: its SQLGlot
package is not importable, and no dependencies were installed. Thus this is
YAML lint evidence only; dbt parsing, SQL contract tests and warehouse
execution remain unverified.

## G09 workflow token scope, 26 Dec 2026

The workflow now grants `GITHUB_TOKEN` only `contents: read`; omitted
permissions are disabled. Both checkout steps set `persist-credentials:
false`; the isolated PostgreSQL fixture URL is folded to satisfy strict line
length lint. `actionlint .github/workflows/ci.yml` and strict yamllint over the
workflow and dbt metadata passed, and
`tests.test_ci_workflow_contract -v` passed **5/5**, including the new
least-privilege assertion. A concurrent push placed `fe0a848` on `origin/main`
and started run [51927267791](https://github.com/imtarget05/DataForge/actions/runs/51927267791)
before this session detected it. After the first cancellation request, API
polling showed attempt 2 in progress; this session did not request a rerun. I
submitted cancellation again. The run-level conclusion is `cancelled`, but
the attempt 2 job log shows that installation, 410 unit tests, and the Gold
step completed despite the cancellation request. The dependency audit step
failed because it found known advisories; the `python` job and run-level
conclusions are `cancelled`.

The loopback database guard and schema cleanup orchestration live in
`scripts/gold_ci_isolation.py` so their contracts do not import Mage.
`tests.test_gold_ci_isolation -v` passed **4/4** with synthetic URLs and
mocked connections. Wrong scheme, host, port, database, user, password,
missing isolation marker, query and fragment fail before connection. Success
and injected exercise failure both drop only the same UUID-named schema that
the helper created. Invalid database identity makes zero connection calls.
No PostgreSQL service was contacted by these unit tests.

## Hosted Gold publication and Mage evidence, 26 Dec 2026

The `python` job log in attempt 2 of
[run 51927267791](https://github.com/imtarget05/DataForge/actions/runs/51927267791)
at `fe0a848` shows the `Gold publication and Mage pipeline on isolated
PostgreSQL` step **success**. The fixture used the workflow's ephemeral
PostgreSQL 16 service and a disposable schema. Mage CLI passed bounded, full,
delete and delete retry paths. Four separate PostgreSQL writers queued on the
advisory lock; three committed and the one-cent mismatch rolled back. Replay,
manifest, source schema rejection and snapshot checks passed. Unit discovery
was **410/410** and `ml-lifecycle` passed. The full workflow does not pass:
the dependency audit still reports Mage-chain advisories, and the run-level
conclusion was cancelled. This proves the synthetic Gold contract on a hosted
runner, not production scheduler firing, capacity, or RTO/RPO.

A later push at `646af92` started
[run 51927959106](https://github.com/imtarget05/DataForge/actions/runs/51927959106)
with the extracted fixture URL guard. GitHub marked the run `cancelled` by
`@imtarget05` during dependency installation, before the Gold step. Its
ML lifecycle log had already emitted the promotion and rollback `PASS`
payload, but the job was interrupted before finishing. This run supplies no
new completed Gold evidence. Avoid interpreting the cancellation as an
application test failure.

## Mage dependency pin boundary, 26 Dec 2026

The [PyPI metadata for mage-ai 0.9.81](https://pypi.org/pypi/mage-ai/0.9.81/json)
declares exact pins for `aiohttp==3.10.0`, `cryptography==42.0.4`,
`jupyter-server==2.14.1`, `paramiko==3.5.1`, `Pillow==10.3.0`,
`PyJWT==2.6.0`, `setuptools==70.0.0`, `tornado==6.4.2` and
`Werkzeug==3.0.3`; it also constrains `requests~=2.31.0`. These are ten
of the twelve vulnerable package identities in the 2026-12-26 local core
audit report. The current PyPI latest version check returned `0.9.81`.
Thus a normal resolver cannot move those packages to fixed versions while
retaining this Mage release. `notebook` is transitive and `pip` belongs to
the verification environment. The report's finding counts are not proof
that every issue is reachable in DataForge runtime paths. Do not add
incompatible overrides or suppress the strict audit merely to make CI green;
an upstream compatible release or a separately tested and reviewed dependency
replacement is needed. G06 remains open.

## Hosted recheck after browser and CDC contract changes, 26 Dec 2026

[Run 51930220771](https://github.com/imtarget05/DataForge/actions/runs/51930220771)
at `a31793e` finished with the `public-demo-browser` and `ml-lifecycle`
jobs successful. The `python` job passed **415/415** unit tests, compileall,
and the isolated PostgreSQL Gold/Mage fixture: bounded, full, delete and
delete retry runs plus four waiting writers with three commits and one
rollback. Its strict dependency audit failed, so the job and full workflow
remain **failure**. This is completed hosted evidence for those tests, not a
clean security gate, production scheduler run or end-to-end CDC recovery.

## Local continuation recheck, 27 Dec 2026

The current curated Python 3.12 contract selection passed **268/268** tests,
including CDC quality, workflow contracts, model promotion, and the demand
candidate/serving suites. `actionlint .github/workflows/ci.yml`,
`yamllint -s .github/workflows/ci.yml`, and `git diff --check` exited 0. The
workflow was not changed or triggered. This local check does not resolve the
strict Mage dependency advisories or provide hosted-runner evidence; G06
remains open.

## Full local unittest discovery, 27 Dec 2026

The complete `python -m unittest discover -s tests -q` run passed **488/488**
with the already-installed `/private/tmp/dataforge-demand-serving-venv`
(Python 3.12.13); no package was installed. The run environment explicitly
unset database, source, CDC sink and MLflow tracking URLs. This covers all 48
checked-in unittest modules, including the current demand manifest and API
guards. No Docker or hosted CI command was run. Full local unit discovery does
not close G06's Mage advisory findings or establish real-source, deployed
warehouse, production capacity, or production recovery acceptance.
