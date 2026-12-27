# DataForge local contract follow-up — 2026-12-22

## Changes verified

- The CDC replay loader normalizes empty replay environment values to an
  unbounded snapshot and validates supplied date bounds before opening a
  database connection. Its output test accepts an empty snapshot only when the
  full CDC state schema is present.
- The CDC source/sink quality gate compares aware timestamps as UTC instants,
  so equivalent offsets reconcile. Invalid or timezone-naive timestamps count
  as mismatches and produce the regular failed quality-gate result. Each
  database's reads now share a read-only repeatable-read snapshot.
- The Kafka sink now routes records through one `persist_and_commit` helper.
  Synthetic tests verify database persistence errors do not commit offsets and
  that an invalid envelope's raw/quarantine writes complete before committing
  exactly `offset + 1`.
- Kafka and PostgreSQL clients close when sink connection or quarantine-schema
  initialization fails during startup; mock tests cover both failures.
- Shutdown cleanup uses nested `finally` blocks so a Kafka close exception
  cannot skip PostgreSQL connection close; a synthetic poll/close failure test
  verifies both close attempts.
- The consumer constructor contract is tested in-process: stable group ID,
  manual commits, `earliest` reset, one record per poll and clean idle shutdown.
- A synthetic new Kafka coordinate carrying a stale source event reaches the
  canonical upsert, whose same-partition source-offset predicate rejects the
  older state; the successfully persisted raw coordinate is then acknowledged
  by committing exactly the next Kafka offset.
- Forecast candidate promotion now requires the operator's expected current
  MLflow champion alias. Mock tests verify a missing revision fails closed, a
  stale revision does not mutate model tags/alias/serving manifest/audit, and a
  matching revision promotes and records the prior version.
- Revenue analytics now uses a bounded keyset page (1..100), SQL-bound cursor
  date and limit values, and HMAC-signed cursors scoped to the dataset, dates,
  and currency. Unknown dataset IDs return 404; tampered or cross-filter
  cursors fail closed. The dashboard follows page cursors up to 100,000 rows,
  then asks for a narrower date range. A synthetic Node harness executes the
  rendered dashboard script against two fake pages and verifies its second
  cursor request and aggregate totals. Decoder splitting uses fixed SHA-256
  signature length; a fixture places the delimiter byte inside the binary
  signature and verifies the cursor still decodes. Cursors carry a Gold
  row-count/latest-`updated_at` marker; read-only repeatable-read requests
  return 409 when the marker changes between pages, and the dashboard requests
  a restart instead of merging the changed result. Synthetic insert/update/
  delete cases each invalidate an older page cursor; the delete case preserves
  the max timestamp to prove row count is checked as well.
  The route also accepts the v2 `from`/`to` date names while preserving the
  original `start`/`end` aliases; duplicate or mixed aliases for one boundary
  fail closed before database access. Revenue responses expose `as_of` and
  `currency` aliases alongside the existing freshness object. A separate
  authenticated `/v1/analytics/freshness` route returns dataset watermark,
  lag seconds, stale state and CDC lag; in-process checks cover authorization,
  allowlisting, duplicate-filter rejection, empty Gold, and sanitized storage
  failure. Both analytics routes reject unknown parameters and query strings
  over 2 KiB before DB access.
- Synthetic mart tests cover valid replay parameterization, invalid replay
  bounds before connect, empty snapshots, tombstone cleanup and numeric
  destination limits. The complete empty loader-to-transformer-to-exporter
  path verifies stale fact and Gold cleanup without an upsert.
- Pipeline-run HTTP handling no longer executes DDL. The explicit ledger
  migration now provisions a missing table and upgrades existing installations;
  mock migration tests cover both paths and request tests assert no `CREATE
  TABLE` is issued by the API. Pipeline requests with missing/unknown fields or
  a non-object body fail closed before database access; omitted pipeline names
  no longer silently select the batch job. Terminal idempotent replay returns
  only public run status fields and omits internal request/caller hashes.
  Idempotency keys are preserved exactly and limited to 1–200 visible ASCII
  characters; whitespace, controls, and Unicode are rejected before DB access.
  Replay-window bounds count both endpoints: exactly 366 calendar days pass
  the loader contract and 367 are rejected before database/Mage access.
  The general `/v1/pipeline-runs` route is restricted to the batch pipeline;
  CDC runs without a bounded window are rejected, and `/v1/replays` requires
  the CDC pipeline plus its replay window. Unexpected runner exceptions are
  mapped to a sanitized terminal `execution_error`, rather than leaving a run
  pending or returning the exception text.
- CDC v1/v2 JSON Schemas now reject whitespace-only event and booking IDs,
  matching the sink validator. Synthetic tests check both versions and both
  identifier fields against JSON Schema and consumer validation.
- Lineage responses now expose `manifest_status` (`missing`, `invalid`,
  `dataset_not_in_manifest`, or `loaded`) so declared-graph fallback is
  distinguishable from a successfully loaded dbt model. Synthetic regressions
  cover missing, malformed, absent-resource and loaded manifests.
- The WSGI boundary now validates or generates an `X-Request-ID`, stores it in
  the request environment and returns it on every response. A sanitized
  in-process health-route test covers valid and malformed IDs.
- `GET /readyz` now fails closed unless config and the Gold/run-ledger tables
  plus route-required columns are present; `LIMIT 0` queries validate table
  shape without scanning data. Missing schema and database errors return a generic 503.
  In-process tests mock the PostgreSQL connection and do not check live DB
  readiness. `/healthz` now aliases the existing liveness route for the v2
  probe path; it performs no dependency checks.
- The live CDC mart E2E now compares ordered content fingerprints for fact and
  Gold tables after replay, in addition to row counts. It reports only
  fingerprint stability booleans, not row contents. The generated PostgreSQL
  fingerprint queries parse successfully with the installed `sqlglot` dialect
  parser in an in-process contract test.
- Runtime lineage has a same-process route integration regression: a synthetic
  query is parsed after a fake cursor succeeds, then the authenticated WSGI
  route exposes bounded in-memory column-access observations while omitting
  `customer_email` and raw SQL text.

## Local evidence

Commands run in the DataForge repository:

```sh
.venv/bin/python -m unittest tests.test_cdc_mart_contract -v
.venv/bin/python -m unittest tests.test_cdc_quality_gate -v
.venv/bin/python -m unittest tests.test_quality_and_aggregation -v
.venv/bin/python -m unittest tests.test_lineage_manifest -v
.venv/bin/python -m unittest tests.test_retraining_gate tests.test_retraining_exporter_contract -v
.venv/bin/python -m unittest tests.test_analytics_request_validation tests.test_dashboard_shell tests.test_dashboard_pagination -v
.venv/bin/python -m unittest discover -s tests -q
.venv/bin/python -m compileall -q analytics_server.py booking_feature_dataset.py daily_forecast_features.py retraining.py train_forecast.py train_fraud_model.py scripts data_exporters data_loaders infra transformers tests
actionlint .github/workflows/ci.yml
yamllint -s .github/workflows/ci.yml dbt/models/sources.yml dbt/models/lineage.yml
.venv/bin/python -m pip check
git diff --check
gitleaks dir --baseline-path /tmp/dataforge-gitleaks-2026-12-21.json --no-banner --redact=100 --exit-code 0 --timeout 120 --log-level error --report-format json --report-path /tmp/dataforge-gitleaks-new-2026-12-22.json .
.venv/bin/pip-audit --path .venv/lib/python3.12/site-packages --format=json --timeout 10 --progress-spinner=off -o /tmp/dataforge-pip-audit-2026-12-22.json
```

Result: CDC mart contract tests **14 passed**, CDC quality-gate tests **11
passed**, lineage tests **20 passed**, retraining gate/exporter tests **16
passed**, analytics route/dashboard, lineage, CDC and pipeline contract tests
**96 passed**, and the full suite **215 passed**. Compile, workflow/YAML lint,
pip metadata consistency,
SBOM/CI contract tests (**6 passed**), extracted dashboard JavaScript syntax
check with Node **v26.5.0**, and whitespace checks passed. Gitleaks
found **zero new matches** compared with the 2026-12-21 baseline. The current
tree still has the
same three `generic-api-key` matches in bundled Jupyter JavaScript under
`.venv`; prior sanitized inspection identified these as `FourKeyMap`
declarations/exports, and `.venv` is ignored by Git.

## Limits

- These CDC checks use synthetic rows and mocked connections. They do not
  establish live source-to-sink reconciliation, PostgreSQL transaction
  behavior, Kafka delivery, Mage execution, or dbt mart reconciliation.
- Repeatable-read snapshots are taken independently per database; they do not
  create an atomic source-to-warehouse snapshot. Live reconciliation needs a
  quiescent source and a caught-up CDC sink.
- The runtime-lineage route test uses a fake database cursor and calls the
  WSGI application directly. It does not verify a real HTTP server, live
  database lineage capture, persistence across restarts, or complete
  output-to-input lineage.
- The analytics pagination tests use an in-process WSGI call and a mocked
  PostgreSQL cursor. No live HTTP or Gold database call was made. The only
  permitted dataset is the local `gold_daily_revenue` fixture and access uses
  one shared bearer token; per-tenant dataset authorization remains absent.
  The current source and canonical event tables in `infra/init-source.sql` do
  not carry a tenant key, and the API resolves no principal or tenant claim.
  Therefore adding a caller-supplied tenant filter would not be safe isolation;
  DATA-22 tenant authorization requires a versioned tenant-bearing source,
  canonical/fact/Gold schema and server-derived principal mapping first.
  Pages are separate database reads, not one cross-request snapshot; concurrent
  Gold updates are detected by the row-count/latest-`updated_at` marker and
  cause a restart. This marker depends on normal writers updating the Gold
  timestamp; unusual out-of-band writes or long-running transactions are not
  proven by the synthetic test.
  Kafka backlog is sampled only on the first page; subsequent pages report
  `not_checked` internally and the dashboard retains first-page freshness.
- The v2 DATA-19 contract requires real PySpark batch/stream parity and
  checkpoint restoration. PySpark, Delta Lake and `spark-submit` are absent
  locally. No new software was installed, so DATA-19 remains NOT_RUN; a
  Python-only substitute would not prove the specified Spark behavior.
- DATA-23's alias revision guard is verified through in-process MLflow mocks.
  The `--approved-by` CLI value remains an operator assertion, not authenticated
  approval, and multi-host alias compare-and-set is not established.
- Follow-up DATA-23 rollback hardening: the request now requires both target
  and expected current model versions. Under a host-local OS file lock, the expected
  version must match both the serving manifest and MLflow `champion` alias;
  the registry-returned target version is checked before alias/manifest writes.
  Rollback and candidate promotion share `.promotion.lock` on the host.
  Mocked in-process tests cover mismatched registry identity and stale expected
  revision, both with no alias, manifest, or audit mutation. The local suite
  passes 228/228; all 86 tracked Python files compile and `git diff --check`
  passes. A broad `compileall .` also traverses Mage's Jinja `.py` templates in
  `.venv` and reports their expected template syntax as Python errors, so it is
  not used as the project compile result. This does not
  establish multi-host compare-and-set; the live MLflow rollback E2E was not run.
- DATA-23 rollback failure ordering: monitoring observations are cleared only
  after the serving manifest is atomically replaced. A simulated manifest
  replace failure leaves monitoring untouched and restores the prior alias; a
  simulated monitoring-reset failure restores both the prior manifest and
  alias. These in-process failure injections do not exercise a real MLflow
  registry or durable monitoring database.
- DATA-23 rollback success-path unit coverage verifies the new manifest is
  visible before monitoring reset, then checks alias, metrics and success audit
  contents. Together, current mocked rollback unit cases pass; live MLflow API
  and database behavior remain unverified here.
- DATA-23 audit-write failure handling now returns the committed rollback
  result with `audit_status=write_failed` instead of throwing after alias and
  manifest have changed. The rollback E2E requires `audit_status=recorded` for
  success. In-process mocks verify both recorded and failed audit outcomes;
  WSGI route tests verify the committed `write_failed` status is returned to
  callers and that omission of `expected_current_version` is rejected before
  the rollback function runs. The live rollback E2E remains unrun;
- DATA-23 promotion audit-write handling now mirrors rollback reporting:
  after MLflow alias and both candidate/serving manifests are committed, an
  audit-file `OSError` returns `status=promoted,audit_status=write_failed`
  instead of raising an exception that could mislead the operator. Mocked tests
  verify both normal `recorded` and failed audit writes, including the committed
  alias/manifest state; the live MLflow promotion E2E now requires
  `audit_status=recorded`. `scripts/e2e_forecast_retraining.py` now passes using
  a temporary local SQLite MLflow registry and synthetic CSV: candidate WAPE
  0.004109 vs seasonal-naive baseline 0.029238 (156 train/40 holdout rows),
  missing approval and failed metric gate leave champion unset, then explicit
  approval promotes version 1 with one audit record. These are fixture-only
  metrics and local MLflow behavior, not production model quality or hosted
  registry evidence.
- DATA-23 promotion commit compensation now snapshots the old serving and
  candidate artifact bytes before changing registry state. If either manifest
  replacement fails after alias update, it restores both artifact files, the
  old champion alias (or removes a newly created alias), and the candidate's
  prior promotion tags. Atomic file writes use a same-directory temporary,
  `fsync`, and `os.replace`. An injected failure on the second manifest write
  verifies byte-for-byte artifact restoration, removal of a newly created
  champion alias, and restoration of pre-existing version tags. Together with
  the existing-alias case, this covers both first-promotion and replacement
  compensation paths. Failure injection uses a mocked MLflow client; the
  separate happy-path E2E passed against temporary local SQLite MLflow.
  Power-loss and multi-host coordination remain unverified.
- DATA-23 rollback target contract: rollback now loads the validated candidate
  manifest for the requested MLflow run and restores that candidate's feature
  version and training cutoff with its model version/URI. Candidate model name
  and tracking URI must match the active serving contract. A missing contract,
  mismatched model/registry identity, duplicate target identity, malformed
  target file, or symlink escaping the candidate directory fails before
  changing the champion alias. Focused
  rollback tests pass 30/30; the complete local suite passes 343/343,
  `compileall` passes for the changed Python files, and `git diff --check` is
  clean. This uses synthetic manifests and mocked MLflow; live registry,
  multi-host coordination, and deployment rollback remain unverified.
- DATA-18 sensitivity filtering now normalizes camelCase boundaries before
  applying the column-name denylist. Runtime and compiled-SQL lineage tests
  verify `customerEmail`, `emailAddress`, `customerID`, and `firstName` are
  suppressed while safe columns remain visible. Lineage tests pass 39/39 and
  the complete local suite passes 344/344; changed Python files compile and
  `git diff --check` is clean. This closes the naming-style bypass in local
  filtering only; complete runtime lineage, governance metadata coverage, and
  access review are still open.
- DATA-18 dbt governance metadata now reads dbt's generated `config.meta`
  location in addition to resource-level metadata and exposes dataset
  classification alongside owner/retention. A manifest-shaped synthetic test
  verifies `finance-analytics`, `internal`, `90d`, and grain values are returned;
  malformed/missing metadata still uses explicit defaults. Lineage tests pass
  39/39 and the complete suite passes 344/344; changed Python files compile and
  `git diff --check` is clean. A read-only query of the current generated
  manifest resolves `gold_booking_state_reconciliation` to owner
  `finance-analytics`, classification `internal`, and retention `90d`;
  `gold_daily_revenue` is absent from that manifest and still uses the declared
  fallback. This does not prove completeness or correctness of governance
  declarations across every dataset.
- DATA-18 now supports a separate `DATAFORGE_LINEAGE_TOKEN`; when configured,
  the analytics bearer receives 401 for `/v1/lineage` and the governance bearer
  receives 200 in a WSGI test. Without the dedicated token, local compatibility
  falls back to the analytics bearer. README documents the boundary. Lineage
  tests pass 40/40 and the complete suite passes 345/345; compile and diff
  checks pass. This is shared-token endpoint separation, not per-user RBAC or
  a completed access review.
- DATA-18 lineage responses now include `column_classification` for visible
  manifest columns, resolving dbt column `config.meta` and resource `meta`.
  Sensitive column names are excluded from the visible column list, mapping,
  and lineage dependencies. Manifest fixtures verify `internal`/`public` values
  while `customer_email` and `api_token` stay absent. Runtime-only observations
  without manifest metadata now explicitly return `unspecified`; an in-process
  test verifies this fallback. An authenticated WSGI test verifies dataset and
  visible-column metadata while ensuring a `customerEmail` output and its
  `email` source do not appear in the response. Lineage tests pass 42/42; full
  suite 347/347, compile, and `git diff --check` pass. `unspecified` is not a
  governance classification and catalog coverage remains open.
- DATA-18 runtime lineage now preserves result-column to physical-source-column
  mappings instead of grouping source accesses under their own names. Synthetic
  in-process SQL coverage includes aliases, CTEs, nested subqueries, UNION,
  qualified joins, exclusion of filter-only columns, and no attribution for
  ambiguous unqualified joins. The SQLite table adds `output_column_name`
  idempotently; a legacy-schema fixture verifies the old rows remain readable
  across process-cache reset. Lineage tests pass 44/44 and the full suite passes
  350/350; changed Python files compile and `git diff --check` is clean.
  Wildcard projections and unresolved/ambiguous columns are still omitted;
  selected-query runtime evidence is not complete lineage for every query or a
  live database/HTTP acceptance run.
- DATA-19 Spark connector startup now refuses to resolve Maven coordinates or
  download a connector. It requires `SPARK_KAFKA_CONNECTOR_JAR` to name an
  existing local ZIP/JAR and loads PySpark only after that check; builder tests
  verify only the local `spark.jars` setting and no repositories/packages.
  The project `.venv` has no PySpark, while read-only inspection found a cached
  connector JAR and a prior temporary PySpark target directory. No package was
  installed or downloaded by this continuation. The Spark batch/stream test was
  not run and DATA-19 remains NOT_RUN: the user explicitly prohibited rerunning
  rehearsal, and source broker/warehouse isolation is not proven. Focused guard
  tests pass 2/2, the full in-process suite passes 352/352, and compile passes.
- DATA-22 FastAPI boundary now has an in-process regression test for duplicate
  Authorization headers, repeated tenant parameters, and an unconfigured
  deployment tenant. Each fails closed before invoking the Gold query. A
  bounded-retention test seeds 10,001 synthetic
  audit rows, makes one ASGI request, then reads via a fresh SQLite connection:
  exactly the latest 10,000 remain and the new request outcome is durable.
  Focused DATA-22 tests pass 4/4. The latest complete suite, including DATA-18
  lineage and DATA-19 local-dependency guards, passes 357/357; compile and
  `git diff --check` pass. No browser, server, DB, or Docker E2E was started in
  this continuation.
- DATA-20 Debezium normalization now has an additional `persist()` contract
  regression for PostgreSQL `public.booking_events`: synthetic create/update
  image normalization and delete `before` image handling both preserve the
  exact raw envelope while canonical writes infer schema v2, drop PostgreSQL
  `updated_at`, retain currency and source position, and mark deletes. Focused
  test passes 1/1. A duplicate-coordinate replay test verifies an identical raw
  envelope makes no canonical write, then commits Kafka offset only after the
  database idempotency check succeeds. Full in-process suite passes 359/359;
  compile and diff checks pass. No source table, Kafka topic, or Connect endpoint
  was read in this continuation; live source provenance/WAL delivery acceptance
  remains unrun.
- DATA-23 synthetic retraining/promotion E2E rerun (2026-12-22 17:53 +07):
  `.venv/bin/python -m scripts.e2e_forecast_retraining` exited 0 with
  `result=PASS`. It used the checked-in 210-row synthetic CSV, a temporary
  SQLite MLflow registry, and in-process WSGI calls; its temporary database and
  artifacts were removed by the script. Chronological 156/40 train/test split
  produced candidate WAPE 0.0041089 versus seasonal-naive 0.0292378. Missing
  approval and a candidate tied with baseline did not create a champion;
  unauthenticated and invalid-admin calls returned 401. Synthetic operator
  approval returned 200, recorded one audit event, and promoted version 1 with
  matching feature version and cutoffs. This confirms only the local synthetic
  candidate/promotion flow. It does not prove representative forecast quality,
  external identity, durable/shared MLflow, actual rollback recovery, or a
  scheduled Mage run.
- DATA-23 artifact isolation follow-up: prediction, drift monitoring, and
  rollback previously resolved `forecast_model.json` under the repository's
  default `artifacts/` even when candidate promotion used
  `DATAFORGE_ARTIFACTS_DIR`. They now share `_forecast_manifest_path()`, which
  resolves the configured artifact directory. New in-process tests configure a
  fresh temporary directory and verify that prediction, drift, and rollback
  fail closed because that directory has no manifest, without falling back to
  the repository artifact. The pre-existing prediction test now configures
  that directory explicitly. Focused path/analytics tests pass 60/60 and the
  full suite passes 361/361; this enables safer isolated lifecycle runs but
  does not itself prove real MLflow rollback or deployment isolation.
- DATA-23 serving identity check: prediction now resolves the registered
  version by model name/version, checks the registry version and `run_id`
  against the manifest, then loads the registry-returned source. It does not
  trust a manifest model URI to select arbitrary code. In-process tests verify
  both version and run mismatches fail before model load; prediction response
  coverage verifies a matching registry identity. Focused analytics/model-path
  tests pass 63/63; the complete suite after the change passes 365/365.
  This adds one registry lookup per prediction and proves local control flow,
  not registry availability, authorization or latency under production load.
- DATA-24 model readiness contract: `/readyz/model` now requires a present
  compatible manifest, matching MLflow version/run identity, and a successfully
  loaded object with a callable `predict`. The single loaded model is cached by
  tracking URI/name/version/run/source within the process; a new version loads
  independently. In-process tests cover missing manifest, version/run mismatch,
  model-load failure, and repeated successful probe without another load.
  Focused analytics/model-path tests pass 63/63. The isolated MLflow E2E passed
  model readiness for promoted versions 1 and 2, returned 503 for a mismatched
  run ID, then returned ready after rollback to v1; this checks local process
  behavior, not a Kubernetes probe or multi-host cache.
- DATA-24 FastAPI readiness route: `analytics_api` now exposes `/readyz/model`
  by dispatching to the WSGI readiness contract. Its ASGI TestClient regression
  verifies missing manifest and registry failure return generic 503, successful
  readiness returns 200, and internal failure text is not leaked. Focused
  FastAPI/model readiness tests pass 8/8. This does not start a server or
  validate Kubernetes routing. The full DataForge suite passes 365/365 after
  this change; compile, whitespace, actionlint, yamllint, and pip check pass.
- DATA-23 isolated rollback E2E rerun: `scripts/e2e_forecast_rollback.py` now
  creates two model versions in a temporary SQLite MLflow registry, stores the
  serving manifest and monitoring database in the same temporary directory,
  and never reads or rewrites repository artifacts. The E2E exited 0 with
  `result=PASS`: version 2 was promoted, its manifest run ID was intentionally
  mismatched with the registry and prediction failed closed, unauthenticated
  rollback returned 401, authorized rollback restored
  version 1 with one audit record, and prediction served version 1 afterward.
  It cleared one prior monitoring observation and post-rollback drift returned
  `unknown` with one newly recorded window. `TemporaryDirectory` removed the
  synthetic registry, model files, manifest, and monitoring DB. This proves a
  single-process local rollback path with synthetic fixture data only; it does
  not prove multi-host locking, durable external MLflow, real labels, or a
  deployed rollout/rollback. The latest run also confirmed the MLflow run's
  `dataset_sha256` and `source=csv_fixture` match the candidate manifest, and
  both pre/post-rollback predictions returned the expected model run ID.
- G06/G09 local static recheck (2026-12-22 18:00 +07): `actionlint
  .github/workflows/ci.yml`, `yamllint -s .github/workflows/ci.yml
  dbt/models/lineage.yml dbt/models/sources.yml`, and `.venv/bin/python -m pip
  check` all exited 0; pip reports no broken requirements. This checks workflow
  syntax and installed dependency consistency only. The previously observed
  vulnerability and license findings remain unresolved, no package was
  installed/changed, and no hosted CI was triggered.
- DATA-24 read-only readiness recheck (2026-12-22): `kubectl version --client
  --output=yaml` reports v1.36.1 and `kind get clusters` reports no local
  clusters. Eleven kube contexts are configured, but their ownership and
  authorization are unknown; no context was selected and no cluster API was
  contacted. No image, workload, Docker resource or cluster resource was
  created or changed. Authorized rollout/rollback evidence remains unavailable.
- AWS API emulator evaluation: `NOT_APPLICABLE`. A repository source/config
  scan found no AWS SDK imports or AWS API calls. AWS variables and a Redshift
  endpoint occur only in Mage's unused generated `io_config.yaml` template,
  EMR/S3 examples are comments in generated `metadata.yaml`, and one unit test
  injects a synthetic secret to verify exporter redaction. No AWS endpoint or
  credential was used; adding an AWS integration would expand scope without a
  DataForge AWS use case.
- DATA-23 incomplete-compensation reporting: if alias/tag/artifact restoration
  itself fails, `PromotionCommitError` marks the outcome `unknown` and carries
  only bounded compensation failure categories. The promotion CLI emits a
  machine-readable JSON result with non-zero exit rather than a traceback that
  could imply a clean rollback. Failure injection simulates artifact commit
  failure plus alias-delete failure and verifies `status=unknown`, retained
  original artifacts, and the CLI JSON. Registry state is intentionally treated
  as uncertain until an operator reconciles it; no live MLflow failure was run.
- DATA-17 scheduled retraining guard and label source: the exporter now
  requires a typed boolean `labels_available`; a drift result with `false`
  skips before trainer launch, even when the supplied frame has 30 fixture
  rows. The drift API reports labels available only when the USD Gold mart has
  at least 30 contiguous calendar days after the model `train_end`. Mage's
  scheduled loader reads the Gold USD series with a read-only repeatable-read
  transaction, rejects duplicate/negative/non-contiguous daily rows, and passes
  that frame to the trainer via a private temporary CSV removed after success
  or failure. Mocked tests cover the loader SQL/read-only session, daily-label
  validation, 30-day availability calculation, no-trainer path for false labels,
  and supplied-frame handoff. The Mage E2E refuses to start without a dedicated
  synthetic warehouse URL distinct from configured source/warehouse URLs.
  No live warehouse labels were read and the Mage E2E was not run; actual data
  sufficiency, timed scheduler firing and full retraining evidence remain open.
- DATA-21 lineage HTTP contract follow-up: `/v1/lineage` now rejects unknown
  parameters, malformed query strings, and query strings above 2 KiB before
  manifest resolution. `tests.test_lineage_manifest` passes 23/23 in-process;
  this does not prove live HTTP or runtime lineage persistence.
- DATA-21 grain metadata follow-up: dbt source metadata declares booking grain
  for facts and `(event_date,currency_code)` for both Gold marts; dbt lineage
  models declare the same daily currency grain. The lineage API returns that
  metadata, with `unspecified` for malformed or absent manifest values instead
  of inferring a grain. YAML/API unit checks pass; dbt CLI execution and live
  warehouse contract results remain unverified in this environment.
- DATA-21 uniqueness-test coverage follow-up: both standard Gold and CDC Gold
  composite-grain SQL tests are now compiled by substitution and executed with
  synthetic SQLite rows. Each returns no violation for distinct dates/currencies
  and reports the duplicate `(event_date,currency_code)` group when injected.
  `tests.test_dbt_source_test_syntax` passes 3/3 and the full DataForge suite
  passes 228/228. This verifies the SQL test logic locally; dbt compilation and
  execution against the warehouse remain unverified.
- DATA-21 reconciliation-test coverage follow-up: both dbt reconciliation
  models and their failure queries are macro-resolved, transpiled from
  PostgreSQL to SQLite, then run against synthetic paid/cancelled USD/EUR rows.
  Clean Gold produces no failures; an EUR amount mismatch is returned by each
  dbt test. `tests.test_dbt_source_test_syntax` passes 4/4 and the complete
  DataForge suite passes 229/229. SQLGlot/SQLite execution checks the local
  query logic, not dbt compilation or the live warehouse.
- DATA-22 error-boundary coverage follow-up: a synthetic database timeout at
  `/v1/analytics/revenue` returns sanitized 503 `analytics_unavailable`; the
  injected exception detail is absent. This is an in-process WSGI test and does
  not establish a real database timeout configuration or live HTTP behavior.
- Freshness watermark validation: `_watermark_freshness` classifies missing,
  naive/invalid, future, and valid timezone-aware timestamps. Future timestamps
  are explicitly stale and carry zero non-negative lag; invalid or missing
  timestamps return stale with unknown lag. Fixed-clock in-process cases cover
  each state; no live database timestamp was read in this check.
- The complete DataForge suite later increased to 239/239. `git diff --check`
  passes; targeted `compileall` of `analytics_server.py`, `data_loaders`,
  `scripts`, and `tests` succeeds. A broad `compileall .`
  traverses Mage Jinja templates with `.py` suffixes inside `.venv` and reports
  their template syntax as Python errors, so it is not a valid project-wide
  compile command.
- DATA-17 frame-to-trainer hardening: immediately before launch, the exporter
  now requires the supplied frame itself to contain 30 distinct, contiguous
  USD daily labels after the model manifest's `train_end`, with parseable,
  finite, non-negative revenue values. Missing/invalid tracking URI fails closed. The
  temp CSV is removed after trainer success or failure. Unit tests cover
  duplicate dates, invalid/negative revenue, mixed currency, stale API-vs-frame
  evidence and the private trainer handoff. Full in-process suite: 241/241;
  compile and diff checks pass. No live Gold data, Mage schedule, or external
  warehouse was accessed, so real label sufficiency and timed retraining remain
  unverified.
- G08 forecast-feature microbenchmark rerun: `.venv/bin/python
  scripts/benchmark_forecast_features_inprocess.py` completed three warmup and
  30 measured rounds each for 10,000 and 50,000 synthetic daily rows. Median/p95
  were 38.022/39.018 ms and 149.002/167.795 ms; process peak RSS was
  219,676,672 bytes. The script now separates warmup from measured samples and
  the report is in `docs/benchmarking/inprocess-forecast-features-2026-12-22.md`.
  This measures only in-process validation and feature construction; it is not
  API, database, concurrent-load, capacity, or SLO evidence.
- Regression suite after this checkpoint: `.venv/bin/python -m unittest
  discover -s tests -v` passed 331/331. This is local in-process evidence only;
  external-runtime, weekly-scheduler, security-advisory, and deployment gates
  remain separate.
- G09 local workflow recheck: `actionlint .github/workflows/ci.yml` and
  `yamllint .github/workflows/ci.yml` exited 0; `.venv/bin/python -m unittest
  tests.test_ci_workflow_contract -v` passed 2/2. The tests verify that all
  three requirements manifests are scanned, SBOMs are still enriched and
  retained when scans report findings, and unit/compile steps run after a
  security-audit failure when install succeeded. No hosted workflow was
  triggered; this does not prove hosted runner behavior or clear G06 advisories.
- DATA-16 forecast training/serving feature parity: `/v1/predict` now uses the
  isolated `_forecast_serving_features` builder for the four model inputs.
  Synthetic tests compare its next-day vector against `train_forecast.feature_rows`
  over the same 42-day sequence, and verify malformed history/index fails closed.
  `tests.test_daily_forecast_features` passes 26/26 and the full suite passes
  333/333; scoped `py_compile` and `git diff --check` pass. No model, MLflow,
  database, or HTTP server was started. This closes local vector-formula parity
  only, not forecast retraining via the booking feature store or scale evidence.
- DATA-16 forecast feature-version metadata: forecast candidates now declare
  `daily-revenue-lag-v1` in their MLflow params/report/manifest, and `/v1/predict`
  includes that manifest version in its response. `scripts/e2e_forecast_retraining.py`
  passes with a synthetic 210-row candidate, confirms the version survives into
  the candidate and exercises the existing pending-approval, metric rejection,
  auth denial, promotion and audit cases. A WSGI unit test with a temporary
  manifest and mocked model loader confirms the prediction response returns the
  declared feature version. Serving also fails closed for unknown versions and
  unexpected feature-column lists; a legacy null version remains accepted only
  with the exact supported columns. Full suite passes 335/335. This is synthetic local
  MLflow/WSGI evidence; legacy manifests may still return a null version and
  real-label/production serving evidence remains open. The separate serving E2E
  now asserts response/manifest feature-version equality; it was not run because
  it reads the repository runtime manifest and requires the local serving model.
- DATA-17 Mage exporter candidate contract: `_valid_pending_candidate` now
  rejects candidates whose feature version is missing/unknown or whose ordered
  feature columns differ from `daily-revenue-lag-v1`, and rejects invalid or
  non-contiguous `train_end`/`test_start`/`last_observed_date` metadata before
  returning the candidate for approval. Synthetic exporter tests cover these
  failures along with valid metadata; `tests.test_retraining_exporter_contract`
  passes 13/13. The full suite passes 335/335, scoped `compileall` passes, and
  `git diff --check` is clean. No Mage process or live service was run.
- DATA-17 candidate temporal manifest check: exporter validation now also
  requires canonical ISO `train_end`, `test_start`, and `last_observed_date`,
  `test_start == train_end + 1 day`, and a non-empty holdout ending no earlier
  than its start. It also recomputes exact 80/20 cutoff dates from the label
  frame and rejects a coherent but shifted manifest. Synthetic cases reject
  malformed dates, skipped holdout day, last-observed date before holdout, and
  shifted candidate dates. Exporter contract tests pass 14/14; full suite passes
  336/336; scoped `compileall` and `git diff --check` pass. This validates
  candidate metadata only; source label authenticity remains unverified without
  dedicated warehouse/runtime evidence.
- DATA-17 exporter-to-trainer subprocess rehearsal: `_run_candidate_retraining`
  ran the actual `train_forecast.py` subprocess with the synthetic 210-row
  fixture plus a synthetic USD label column, a mocked drift response, and a
  disposable temporary SQLite MLflow store. The candidate returned
  `pending_approval`, declared `daily-revenue-lag-v1`, and its last-observed
  date matched the input frame; the new cutoff/frame check passed. Temporary
  MLflow/artifacts were removed automatically. The first harness attempt used a
  resolved base-Python path and failed because NumPy was unavailable there; the
  corrected attempt preserved the virtualenv executable path and passed. No
  DB, Mage scheduler, service, or network request was used. This is local
  synthetic subprocess evidence only.
- DATA-17 forecast promotion metadata carry-through: the synthetic
  `scripts/e2e_forecast_retraining.py` now reads the promoted candidate manifest
  and asserts `daily-revenue-lag-v1` plus all three training cutoffs are
  unchanged from the approved candidate. E2E exits 0 with `promoted_feature_version`
  correct and `promoted_cutoffs_match_candidate=true`; full suite passes
  336/336, script `py_compile` and `git diff --check` pass. Temporary SQLite
  MLflow/artifacts only; no production registry or runtime was involved.
- DATA-18 classification redaction: column classification parsing now hides
  sensitive tokens inside composite labels (for example `confidential-pii`),
  and name-based filtering covers additional financial/identity identifiers
  including card numbers, bank accounts, SSNs and IP/device IDs. The new
  synthetic manifest test confirms composite-tagged and identifier columns
  disappear while internal/public columns remain. `tests.test_lineage_manifest`
  passes 38/38; full suite passes 337/337; scoped `compileall` and
  `git diff --check` pass. This is metadata-driven lineage redaction evidence,
  not a broader access-control audit or live warehouse policy review.
- DATA-18 runtime redaction regression: the runtime observation test now also
  feeds synthetic `card_number_hash` and `social_security_number` accesses and
  confirms they are absent from lineage alongside email/token fields. Lineage
  tests pass 38/38; full suite recheck passes 337/337; `py_compile` and
  `git diff --check` pass. No real query text or payload was used.
- G08 benchmark contract hardening: the in-process forecast benchmark validates
  positive finite timings/configuration and asserts the expected `N-14` feature
  row count. New deterministic tests confirm median and nearest-rank p95
  semantics and reject empty/non-finite samples. Benchmark contract tests pass
  3/3. A fresh run measured 10k rows at p50/p95 37.937/38.955 ms and 50k rows
  at 159.324/324.368 ms, with 200,916,992-byte process peak RSS. The high 50k
  p95 indicates substantial local variance and reinforces its microbenchmark
  limitation; no concurrency/capacity claim is made.
  Following this change the full suite passes 340/340; scoped `compileall` and
  `git diff --check` pass.
- Local continuation recheck (2026-12-22): `.venv/bin/python -m unittest
  discover -s tests -q` passed **365/365**. Scoped `compileall` across the
  project Python modules, `actionlint .github/workflows/ci.yml`, `yamllint -s
  .github/workflows/ci.yml dbt/models/sources.yml dbt/models/lineage.yml`,
  `.venv/bin/python -m pip check`, and `git diff --check` all exited 0. Existing
  Pydantic/MLflow dependency warnings appeared during test discovery; tests
  still passed. No Docker, stack, service, source data, remote CI, install or
  deployment action was performed.
- G08 in-process forecast-feature microbenchmark rerun: the existing script
  completed 3 warmups and 30 measured rounds for each 10k/50k synthetic input.
  Latest p50/p95 were 37.946/38.523 ms and 148.508/168.765 ms; peak process RSS
  was 220,348,416 bytes. One 50k sample was 239.398 ms, so host contention or
  run variance is visible. Detailed evidence is updated in
  `docs/benchmarking/inprocess-forecast-features-2026-12-22.md`. This remains
  only a local transformation microbenchmark, not API/database/concurrent load
  or production capacity evidence.
- Synthetic forecast lifecycle E2Es rerun in this continuation:
  `.venv/bin/python -m scripts.e2e_forecast_rollback` and
  `.venv/bin/python -m scripts.e2e_forecast_retraining` both exited 0. Each
  used the checked-in synthetic daily fixture and `TemporaryDirectory` backed
  SQLite MLflow/artifacts; no configured warehouse, Docker, service, or shared
  registry was used. Rollback exercised candidate versions 1/2, registry
  identity fail-closed, readiness, denied unauthenticated rollback, authorized
  rollback to v1, audit and post-rollback prediction. Retraining exercised
  synthetic drift, baseline comparison, no-promotion without approval/after a
  failed metric gate, denied unauthorized approvals, then one approved
  promotion with one audit. Candidate WAPE was 0.0041089 vs baseline 0.0292378
  on 156/40 chronological rows. This remains synthetic local evidence; it does
  not close exact weekly Mage timing, external approver identity, actual label
  sufficiency, representative forecast quality, or shared/deployed MLflow.
- G03 cleanup guard and current read-only resource check: the mock-only
  `.venv/bin/python -m unittest
  tests.test_kafka_synthetic_broker_restore_cleanup -v` passed **14/14**. It
  covers exact resource type/name/ID/run label ownership, missing and wrong
  identity, same-name cross-type collision, network isolation options, and
  fail-closed no-delete cases. Read-only Docker lists filtered by rehearsal
  label and by `dataforge-g03-` name prefix returned no matching container,
  network, or volume. `docker compose -f infra/docker-compose.yml ps -a`
  reported the DataForge source Kafka and PostgreSQL healthy and Connect Up.
  This establishes that no currently discoverable rehearsal-prefixed resource
  remains; it does not prove how the earlier name-mismatch run ended or repair
  its missing cleanup evidence. No Docker resource was created, deleted,
  stopped, or changed, and no rehearsal was rerun.
- G06 SBOM license enrichment: the CycloneDX enricher now recognizes a small
  set of exact standard SPDX license texts only in a matching installed
  version's own `.dist-info` files. The recognition set covers Apache-2.0,
  MIT, MPL-2.0, ISC, BSD-2-Clause, BSD-3-Clause, and PSF-2.0, with fail-closed
  handling for unknown and multi-grant/bundled text. PyGithub 1.59.0 is now
  classified only from its exact installed `github/Repository.py` license
  grant header; versioned upstream source and PyPI metadata agree on LGPL
  v3-or-later. A fail-closed in-memory preview identifies 48 additional
  primary declarations, raising license fields from 178 to 226/230 and leaving
  four bundled/multi-license components unresolved. `SBOM.cdx.json` was not
  modified. Focused tests pass 11/11. This improves declaration coverage only;
  G06 remains open for bundled-license review and vulnerability findings.
- DATA-18 runtime lineage literal redaction: a synthetic in-process SQL test
  selects an arithmetic expression with a numeric literal and a string literal
  beside a physical table column. The lineage stores only the output alias and
  physical source-column dependency; neither literal value appears in the
  in-memory observation. The focused test passes, and `tests.test_lineage_manifest`
  passes 45/45. This verifies the parser path for these literal forms only; it
  does not prove complete SQL dialect coverage or live request behavior.
- DATA-20 Spark sink control-flow contract: mock-only Spark reader/available-now
  tests verify `startingOffsets=earliest`, `failOnDataLoss=true`, the 5,000
  offsets-per-trigger bound, per-partition offset ordering, and that the
  completed batch marker is written only after all synthetic records persist.
  An injected sink failure confirms the marker is not written. Focused tests
  pass 2/2 and the complete suite now passes 370/370. This does not execute
  Spark, Kafka, PostgreSQL, source reads, or checkpoint recovery; V2 DATA-20
  live CDC acceptance remains NOT_RUN under the rehearsal restriction.
- DATA-23 release bundle exporter contract: synthetic in-process MLflow client
  and `LinearRegression` fixtures verify export requires an approved manifest,
  exact champion run/version and approval tags, and candidate WAPE below
  baseline. The bundle includes only the declared feature/model identity and
  coefficients; its SHA-256 matches the written bytes. Publication now writes
  and fsyncs a same-directory temporary file before atomically creating the
  destination with a no-overwrite hard link; injected publish failure removes
  the temporary and leaves no partial target. An existing output file is
  preserved. Focused exporter tests pass 5/5. No registry, inference
  server, container, or network endpoint was started; this does not establish
  the separate-process HTTP inference or container acceptance.
- DATA-23 isolated inference authorization: the HTTP handler now requires one
  and only one `Authorization` header before reading the request body. Direct
  handler unit tests verify duplicate and wrong credentials return 401 without
  consuming the body, while one valid credential still yields the expected
  synthetic versioned prediction. Focused tests pass 3/3. No socket or server
  was opened; deployed HTTP behavior and proxy normalization remain unverified.
- Latest local verification after DATA-20/23/24 changes and placeholder-test
  removal and G06 license enrichment: `.venv/bin/python -m unittest discover
  -s tests -q` passes **382/382**;
  scoped `compileall`,
  `.venv/bin/python -m pip check`, `actionlint .github/workflows/ci.yml`,
  `yamllint -s .github/workflows/ci.yml dbt/models/sources.yml
  dbt/models/lineage.yml`, and `git diff --check` pass. This remains unit and
  static evidence; no live broker, database, inference server, Docker resource,
  remote CI, or deployment action was used.
- DATA-24 manifest rendering now validates the exact exported model identity,
  positive version, canonical last-observed date, feature order/version, next
  index, and finite coefficient/intercept values after verifying the bundle
  digest. Synthetic cases with a correct digest and incompatible model, path-like
  run ID, reordered features, boolean index, non-finite coefficients, or
  noncanonical date are rejected before YAML generation. Image references are
  restricted to the local DataForge tag form. Focused render tests pass 3/3;
  no Kubernetes API, Docker build, or cluster was used.
- Removed four `test_data*_extended.py` files containing 56 placeholder cases
  that only compared constants or asserted `True` and did not invoke product
  code. Their surrounding validation notes remain in the DATA-19/20, DATA-21/22,
  DATA-23, and DATA-24 documents as open-work descriptions, not test evidence.
  Existing substantive focused suites remain the source of local verification.
- DATA-17 promotion boundary now repeats the candidate contract validation:
  direct promotion rejects unsupported feature version/columns and malformed,
  non-contiguous, or stale candidate cutoff dates before creating the lock or
  touching MLflow. Four synthetic rejection cases pass in
  `tests.test_retraining_gate` (28/28). Valid synthetic promotion E2E passes and
  confirms candidate feature version/cutoffs survive into the promoted
  manifest. The full suite passes 341/341; scoped `compileall` and
  `git diff --check` pass. This is local synthetic MLflow evidence only.
- DATA-14 rollback target contract: rollback now resolves the unique candidate
  manifest matching the target MLflow version/run ID, validates its feature and
  cutoff contract, and installs that target's metadata into the active serving
  manifest. Missing/invalid target metadata fails before alias mutation.
  `tests.test_retraining_gate` passes 29/29, including metadata carry-through
  and no-target fail-closed cases; full suite passes 342/342. The synthetic
  promotion E2E still passes; `compileall` and `git diff --check` are clean.
  This is temporary local MLflow evidence, not production rollback evidence.
- DATA-17 future-label rejection: the candidate exporter now rejects any
  supplied event date after the current UTC date before launching the trainer,
  preventing future Gold rows from being treated as observed labels. The
  helper accepts a fixed `as_of` date for deterministic synthetic checks; the
  exporter tests confirm the normal contiguous historical window passes and a
  future row fails. Exporter tests pass 8/8; full suite passes 252/252, and
  `compileall` plus `git diff --check` pass. No live Gold data or Mage pipeline
  was accessed.
- DATA-17 candidate-manifest validation: after candidate-only training exits
  successfully, the exporter now checks model name, positive registry version,
  run ID, tracking URI, resolved artifacts/candidate paths, pending status and
  finite candidate-below-baseline WAPE before returning `pending_approval`.
  Malformed JSON, path escape (including a symlink rejected before target
  read), identity mismatch and invalid metric fixtures fail closed. The
  trainer subprocess receives no `DATAFORGE_*` variables; its test confirms
  the local MLflow tracking URI remains available. Focused exporter tests pass
  13/13; the complete suite passes 263/263. `compileall` and `git diff --check`
  pass. No MLflow or Mage process was run.
- DATA-16 cutoff timezone contract: online feature serving, offline database
  loading, and in-memory materialization now all reject timezone objects whose
  UTC offset is undefined. Synthetic tests assert both database-backed paths
  fail before opening a connection and the pure builder uses the same error.
  The focused feature tests pass 13/13; the complete suite passes 254/254.
  This is input-validation evidence only, not live feature-store or model
  parity evidence.
- DATA-16 event-time validation: the shared online/offline booking aggregator
  now rejects event timestamps without a valid UTC offset before comparing
  them with the point-in-time cutoff. Synthetic online-aggregator and offline
  materializer tests verify the stable `event_time_must_include_timezone`
  contract. Focused feature tests pass 15/15; full suite passes 256/256;
  `compileall` and `git diff --check` pass. This does not add live database
  evidence or close daily-forecast integration or serving-scale gaps. Synthetic
  fraud training and serving already use the same `booking-history-v1` feature
  builder, but do not establish efficacy on representative labels.
- Daily forecast feature timestamp validation: the daily canonical loader now
  also requires a real UTC offset on both cutoff and event datetimes, avoiding
  Python's local-time fallback for a custom `tzinfo` with no offset. Synthetic
  tests cover malformed cutoff and event values; daily forecast feature tests
  pass 17/17 and the complete DataForge suite passes 263/263. `compileall` and
  `git diff --check` pass. This hardens input validation but does not change the deliberate
  booking-grain/daily-revenue feature boundary or prove historical CDC state.
- The analytics query contract now has an explicit synthetic test that both
  page reads and watermark snapshot reads bind the selected currency for USD
  and EUR; this is query-shape evidence, not a live mart freshness result.
- `pip check` only verifies installed package metadata consistency. The
  latest 2026-12-22 advisory query at 00:28:32 +07 returned exit 1 with **277 findings across the
  same 13 packages** as the previous report. Its redacted machine-readable
  report is in `/tmp/dataforge-pip-audit-2026-12-22.json`, not the repository.
  No dependency change was installed or compatibility-tested. This version of
  `pip-audit` does not support an `--offline` flag.
- The workflow was linted locally; remote CI was not triggered.
- Current G09 local-equivalent rerun: `python -m unittest discover -s tests -q`
  passes 257/257; the exact workflow `compileall` command, `actionlint`, and
  `yamllint` pass, and `.venv/bin/python -m pip check` reports no broken
  requirements. No hosted CI or network vulnerability-feed query was run;
  cached package advisory findings remain a separate open security gate.
- Current read-only tool availability check: `spark-submit`, `dbt` and
  `kafka-topics` are unavailable; `kubectl`, `kind` and `helm` binaries exist,
  but `kind get clusters` reports no local clusters. Configured Kubernetes
  contexts remain unverified and unused. This confirms DATA-19/20/24 cannot be
  advanced to their required real-runtime oracles in this local state without
  introducing tools or accessing unverified infrastructure.
- v2 P0 environment check: the project `.venv` has no `pyspark` or
  `kubernetes` Python module. `kubectl version --client --output=yaml` confirms
  only a local kubectl client (v1.36.1); no cluster context or server was
  queried. DATA-19's real PySpark batch/stream checkpoint parity and DATA-24's
  authorized Kubernetes rollout/rollback therefore remain blocked. No package
  was installed and no Docker or cluster resource was created or changed.
- DATA-18 runtime lineage persistence: successful query column observations
  are now batched into the existing SQLite monitoring store, with the same
  64-dataset/128-observation bounds as the process cache. A process-restart
  simulation clears the cache and recovers metadata from a temporary SQLite
  file and reads those observations back through the authenticated WSGI route;
  tests also verify SQL alias/single-table resolution and preserve `unknown`
  for ambiguous unqualified join columns. SQL text and bind values are not
  stored, and restricted columns remain filtered by the lineage route. This is
  local single-host persistence evidence only; no live DB/HTTP capture,
  multi-host behavior, complete expression lineage, or access review is proven.
  Lineage tests pass 25/25 and the complete in-process suite passes 243/243;
  compile and whitespace checks also pass.
- DATA-18 lineage response deduplication: runtime observations are available
  from both the process cache and SQLite, which previously caused identical
  table/column dependencies to appear twice. Dependencies are now deduplicated
  per output column while preserving distinct source-table edges. An
  in-process test writes duplicate synthetic observations to both stores and
  asserts one dependency; `tests.test_lineage_manifest` passes 26/26. The full
  DataForge suite passes 252/252; `compileall` and `git diff --check` pass. This
  improves response quality only; it does not establish full expression
  lineage or multi-host behavior.
- DATA-21 referential-integrity declaration: both `gold_daily_revenue` and
  `cdc_gold_daily_revenue` now declare dbt `relationships` tests from
  `event_date` to `dim_date.date_key`, complementing their existing
  non-null, accepted-currency, composite-grain, and reconciliation checks.
  An in-process YAML contract test verifies both references and the dbt 1.9
  argument form. This has not been executed against a warehouse; live dbt test
  results remain unclaimed. The full in-process suite at that checkpoint passed 244/244;
  compile and whitespace checks pass.
- DATA-21 currency contract follow-up: both reconciliation singular tests now
  explicitly reject NULL currency as well as values outside USD/EUR, and both
  reconciliation models declare non-null output tests for event date and
  currency. Synthetic SQLite execution of the actual Jinja-resolved test SQL
  returns injected NULL and GBP rows while allowing the valid USD row;
  `tests.test_dbt_source_test_syntax` passes 6/6. This is local SQL-contract
  evidence only: dbt compilation/test and warehouse execution remain unverified.
- DATA-20 replay evidence helper: the replay API E2E fingerprint previously
  compared only `cdc_fact_booking_state`, which could miss drift in the Gold
  mart. Its payload-free snapshot now fingerprints both CDC facts and Gold;
  the in-process test verifies both queries return only row counts/digests,
  with no booking payload. The harness now requires an explicitly designated
  synthetic database that matches the analytics API target and requires a
  separately configured source database; its fixed default bearer credential
  was removed. Guard unit tests cover missing/mismatched/shared targets, and
  SQLGlot parses both fingerprint queries. This strengthens the
  harness contract but is not a replay run; no source rows were read and no
  pipeline was triggered. Full suite after guard coverage: 246/246; compile,
  whitespace, workflow lint and YAML checks pass. `pip check` reports no broken
  installed requirements; the separate advisory count remains unresolved.
  The env guard is a configuration assertion, not independent proof of
  physical database identity or network isolation; replay still requires a
  separately verified synthetic target before any execution.
- DATA-20 focused replay guard recheck: the synthetic-target/fingerprint tests,
  API idempotency decision matrix, and canonical/bounded replay-window
  validation pass 5/5 in process. This does not run the replay endpoint or
  Mage against any database; no source or warehouse records were read.
- v2 DATA-22 tenant acceptance remains unimplemented by design: the Gold schema
  has only `(event_date,currency_code)` grain and the current API authenticates
  one local bearer token without tenant claims. A caller-supplied `tenant_id`
  is rejected before database access; adding a filter without tenant-bearing
  source data and principal-to-tenant authorization would imply isolation the
  system cannot prove. The v2 tenant-filter/denial requirement therefore stays
  NOT_RUN until those identity and data contracts exist.
- DATA-23 rollback compensation now verifies the champion alias after restoring
  it. If monitor reset or manifest commit fails and alias restoration fails or
  reads back a different version, the operation raises
  `ModelRollbackCommitError(outcome='unknown')`; the HTTP route returns 503
  with bounded compensation categories. In-process tests cover alias readback
  mismatch and the sanitized response. This is mock-only registry/SQLite
  evidence; no live MLflow rollback was run.
- DATA-23 promotion compensation now also reads the champion alias back after
  restoring it. A mismatched readback raises `PromotionCommitError` with
  `outcome='unknown'`; existing CLI handling emits bounded failure categories.
  Promotion now also verifies the alias immediately after setting it and before
  writing serving/candidate manifests; an unexpected version triggers
  compensation and cannot return `promoted`. The focused retraining/HTTP tests
  pass 71/71, including commit mismatch and compensation mismatch cases.
  The full Python suite passes 250/250; `compileall` and `git diff --check`
  pass. This validates mocked local control flow only: no live MLflow promotion,
  rollback, authenticated approver, or multi-host compare-and-set was exercised.
- DATA-24 readiness was checked read-only: `kubectl` is installed and has
  configured contexts, but `kind get clusters` reports no local clusters.
  Configured contexts were not selected or contacted because their authorization
  and ownership are unverified. No workload, Docker resource, or cluster state
  was created or changed; Kubernetes rollout/rollback acceptance remains NOT_RUN.
- Latest workflow/YAML checks: `actionlint .github/workflows/ci.yml` and
  `yamllint -s .github/workflows/ci.yml dbt/models/lineage.yml
  dbt/models/sources.yml` pass. Ruff's focused import/unused-import checks pass
  on the edited Python files; the broader Ruff run still reports 50 findings
  across the existing code, mostly broad exception handlers, style rules, and
  older test structure. No automated remote workflow ran.
- G09 local dependency/SBOM checks: `.venv/bin/python -m pip check` reports
  `No broken requirements found`; the SBOM PURL/license enrichment and CI
  workflow contract suites pass 6/6. The cached audit still reports 277
  advisories. Offline installed metadata confirms Mage hard pins Pillow,
  PyJWT, and Werkzeug to audited versions, while FastAPI 0.115.12 caps
  Starlette below the first listed fixed release. See
  `docs/security/pip-audit-2026-12-21.md`; no pin change or network audit was
  performed.
- G06/G09 CI scan-scope update: the DataForge workflow now runs pip-audit and
  emits enriched CycloneDX artifacts for `requirements.txt`,
  `requirements-dbt.txt`, and `requirements-ml.txt`; wildcard uploads retain
  all reports even when advisory findings fail the audit step. CI contract
  tests, `actionlint`, and `yamllint` pass; the complete local unit suite
  passes 263/263. A stubbed shell-loop check verifies success and simulated
  dbt-audit failure both retain three reports and three SBOM paths while
  preserving the nonzero finding exit. No remote workflow or vulnerability-
  feed query ran, so per-manifest audit results and advisory remediation remain
  open.
- SBOM enrichment hardening: CLI output is written and fsynced to a same-dir
  temp file, then atomically replaced. Injected replace failure preserved the
  input SBOM byte-for-byte and removed the temp file. `tests.test_sbom_purl_enrichment`
  passes 6/6; focused Ruff import/unused-import checks, compileall and
  `git diff --check` pass.
- The complete DataForge suite after SBOM write hardening passes 225/225.
- No dbt executable or dbt CLI module is available in the current repo-local
  environment. Existing `dbt/target/run_results.json` was generated on
  2026-12-21 and lists 26 successful results, but predates the
  `cdc_gold_currency_grain_unique` test; it is historical evidence only.
- Existing G03 synthetic broker evidence is not full-stack restore or
  production RTO/RPO evidence. No rehearsal was rerun in this follow-up.
- The v2 DATA-19 contract requires real PySpark batch/stream parity and
  checkpoint restoration. PySpark, Delta Lake and `spark-submit` are absent
  locally. No new software was installed, so DATA-19 remains NOT_RUN; a
  Python-only substitute would not prove the specified Spark behavior.
- DATA-23's alias revision guard is verified only through in-process MLflow
  mocks here. Rollback now uses a local OS file lock across host processes; the
  `--approved-by` CLI value remains an operator assertion, not authenticated
  approval, and multi-host alias compare-and-set is not established.
- G09 workflow status handling follow-up: CycloneDX `pip-audit` now records its
  scan exit independently, then enriches any non-empty SBOM even when the scan
  exits nonzero for findings. The workflow still fails on a nonzero scan and
  exposes scan and artifact-enrichment statuses separately in the job summary.
  Contract tests assert the behavior; a local shell stub wrote all three SBOMs
  and returned a simulated finding for `requirements-ml.txt`. The loop enriched
  all three outputs, summarized all three scans and exited nonzero. This uses
  stubs, not a vulnerability feed or hosted Actions runner. The permanent
  workflow behavior regression plus SBOM tests pass 8/8; the full DataForge
  suite passes 264/264. `actionlint`, `yamllint`, scoped `compileall`, and
  `git diff --check` pass.
- DATA-17 label integrity follow-up: the read-only Gold label loader now rejects
  null/unparseable dates and null, NaN, infinite or negative revenue values;
  the Mage output contract applies the same checks. In-process synthetic tests
  cover each invalid case plus valid contiguous daily labels. Focused retraining
  tests pass 42/42 and the full suite passes 265/265. Scoped `compileall` and
  `git diff --check` pass. No Mage scheduler, database service or real label
  data was accessed; exact scheduled cadence and trusted approval remain open.
- DATA-22 query deadline follow-up: the revenue/freshness Gold reads now set a
  transaction-local PostgreSQL `statement_timeout` (default 5,000 ms; accepted
  configuration range 1–60,000 ms) before either query, within the existing
  read-only repeatable-read transaction. Invalid timeout configuration fails
  before database connect; route-level database failures remain sanitized 503s.
  In-process tests verify the parameterized setting, default/configured values,
  and invalid values. The analytics request suite passes 48/48. README documents
  the setting and limit. This does not measure live PostgreSQL cancellation or
  establish tenant isolation/performance.
- DATA-22 readiness/config alignment: `/readyz` now validates the same analytics
  query-timeout setting used by revenue/freshness queries. An invalid configured
  timeout returns sanitized 503 before PostgreSQL connect; in-process test
  verifies this behavior and README documents readiness. Analytics request
  tests pass 49/49; full DataForge suite passes 267/267. Scoped `compileall`
  and `git diff --check` pass. Database schema readiness remains mock-tested,
  not a new live database check.
- DATA-06/11 replay-grain regression: an in-process synthetic incremental CDC
  test now moves a booking from an existing USD/date grain to a new EUR/date
  grain. It verifies the prior Gold grain is deleted after its last fact moves
  and the new grain is rebuilt with exact totals. `tests.test_cdc_mart_contract`
  passes 16/16. This exercises exporter decisions with mocked PostgreSQL; it is
  not a live replay or warehouse reconciliation result.
- DATA-22 timeout boundary verification was strengthened: the request test now
  exercises the real `_query` path with an in-process fake PostgreSQL cursor,
  confirms the transaction-local timeout is set, injects the installed driver's
  `QueryCanceled` exception, and verifies the WSGI response is a sanitized 503.
  This is stronger than mocking `_query` itself but still does not run a
  PostgreSQL server or prove server-side cancellation timing. Analytics tests
  pass 49/49 and the complete suite passes 268/268; scoped `compileall` and
  `git diff --check` pass.
- DATA-11 replay HTTP contract coverage: the positive `/v1/replays` WSGI path
  now has an in-process test proving an authenticated, bounded CDC request
  reaches the pipeline runner with its replay window intact and an idempotency
  key in the separate `replay:` namespace. Existing rejection cases remain.
  Analytics request tests pass 50/50; full suite passes 269/269. Scoped
  `compileall` and `git diff --check` pass. Runner and storage are mocked; this
  is not live replay evidence.
- Data-pipeline idempotency lease now reads `clock_timestamp()` from PostgreSQL
  in the locked existing-run query and uses that value to decide whether a
  running run may be reclaimed. This removes API-host wall-clock skew from the
  lease decision. An in-process contract test verifies the database timestamp
  reaches the decision function and an active run does not launch a second
  runner. Analytics request tests pass 51/51. No multi-host live test or DB
  transaction/clock behavior was run.
- Pipeline runner output handling: Mage subprocess stdout/stderr now go to
  `DEVNULL` instead of accumulating captured output in the API process memory;
  the application does not consume either stream and persists only bounded
  failure categories. Timeout contract test asserts both streams are discarded
  and no capture buffer is requested. Analytics tests pass 51/51 and the full
  suite passes 270/270; scoped `compileall` and `git diff --check` pass. No Mage
  process was started.
- DATA-16 feature route input validation: `/v1/features/booking` now rejects
  duplicate/unknown filters and query strings over 2 KiB before feature lookup;
  malformed or timezone-naive `as_of` gets a distinct `invalid_as_of` response.
  Valid UTC `Z` cutoffs are normalized to aware datetimes. In-process WSGI tests
  cover rejection and forwarding. No feature DB call ran; live fixture and
  tenant authorization remain separate requirements.
- DATA-16 canonical feature validation: visible events now fail closed for
  unsupported event types/currencies, missing or non-integral/negative amounts,
  invalid tombstone flags and signed-64-bit aggregate overflow. The feature
  route maps corrupt stored event data to sanitized 503 instead of treating it
  as a bad booking ID. Missing database configuration also returns 503 before
  connect. Unit/WSGI synthetic cases cover these failures; no feature database
  was read. Focused feature/analytics tests pass 66/66; full suite passes 278/278.
  Scoped `compileall` and `git diff --check` pass.
- DATA-16 mixed-currency feature semantics: booking histories with multiple
  currencies no longer expose a summed `paid_amount_cents` or an arbitrary
  `currency_code`; both scalars are null, while event counts and the
  `multiple_currencies` flag remain. The feature model continues to reject
  mixed-currency snapshots. Online aggregator and offline materializer tests
  verify this contract; forecast feature decision docs record the behavior.
  Focused feature/materializer/retraining tests pass 32/32; full suite passes
  279/279. Scoped `compileall` and `git diff --check` pass. No live DB was read.
- DATA-15/16 mixed-currency consumer audit: the synthetic fraud trainer now
  rejects snapshots with `multiple_currencies`, null amount, or non-USD
  currency before constructing the training frame or fitting either model.
  It also requires exactly one valid feature row for every labeled booking,
  rejecting missing, duplicate, unexpected or malformed snapshots before fit.
  Regression tests assert invalid snapshots cannot reach `LogisticRegression`.
  The online scoring validator already fails closed and the offline materializer
  preserves null scalar fields. Focused feature/training tests pass 26/26;
  full suite passes 281/281. Scoped `compileall` and `git diff --check` pass.
  Verification used only an in-process synthetic fixture; it is not real-label
  fraud evidence or a model-quality result. `pytest` is absent from the local
  environment; the repository's `unittest` runner was used, and no package was
  installed.
- DATA-18 runtime-lineage storage fallback: filesystem `OSError` during
  monitoring SQLite path creation/read/write is now treated like other
  best-effort lineage-storage failures. Successful analytics SQL remains
  successful and the bounded process cache still exposes the observed column
  metadata; it does not claim restart durability when the filesystem rejects
  storage. A synthetic `PermissionError` regression verifies the fallback.
  `tests.test_lineage_manifest` passes 27/27. This remains in-process evidence,
  not live filesystem fault injection or multi-host durability evidence.
  The full DataForge suite passes 282/282 after this follow-up.
- DATA-08/17 forecast-label coercion: `_frame_from_daily_rows` no longer
  converts null/empty values to zero or truncates fractional amounts. It now
  validates daily row shape, canonical date, supported currency and integral
  non-negative signed-64-bit cents before aggregation, and rejects per-day
  aggregate overflow. Tests use synthetic rows for null, missing, empty,
  fractional, boolean, negative and overflow values. Focused forecast/retraining
  tests pass 61/61; full DataForge suite passes 284/284.
  No forecast training, MLflow write, Mage run or database access occurred.
- DATA-08 CSV/frame training validation: all forecast inputs now pass a shared
  pre-fit validator. It rejects non-date or non-midnight daily timestamps,
  duplicate/short datasets, null/non-finite/non-integral/negative or
  out-of-range cents, and invalid or missing currency values when the currency
  column is present. This closes the CSV path that bypassed canonical daily-row
  validation. In-process synthetic cases pass in focused forecast/retraining
  tests (38/38); full DataForge suite passes 285/285. No fit or MLflow write
  was performed.
- DATA-17 eligibility validation: the drift retraining gate now rejects
  fractional, boolean, negative, out-of-range or non-finite/non-integral label
  cents; non-midnight timestamps; malformed cutoff/minimum values; and absent,
  mixed or unsupported currency values before it declares a 30-day window
  eligible. Synthetic tests cover these and preserve the future-date denial.
  The USD currency column is required explicitly, matching the Mage label
  loader contract; tests now supply it and cover missing currency metadata.
  Focused label/exporter tests pass 18/18. This is contract validation only;
  no scheduler, database, trainer process or approval service was run.
  The full DataForge suite passes 286/286 after this follow-up.
- DATA-08 pre-fit side-effect ordering: the forecast trainer now validates its
  input frame before creating the artifact directory or importing MLflow. A
  synthetic malformed-frame regression proves rejection happens without either
  side effect. Forecast/retraining focused tests pass 34/34; full DataForge
  suite passes 286/286. No candidate was trained or registered.
- DATA-17 drift-label as-of alignment: the drift endpoint's label availability
  query now caps Gold dates at the current UTC date (or an explicit test
  cutoff) and independently rejects a reported latest date beyond that cutoff.
  This prevents future-dated Gold rows from making the API advertise an
  eligible window that the candidate gate must later reject. Synthetic
  in-process tests cover the SQL upper bound and future-date response; no
  database was queried. Full DataForge suite passes 286/286.
- DATA-17 trainer subprocess output handling: candidate training no longer
  captures stdout/stderr because the pipeline consumes only the exit code and
  candidate manifest. Both streams go to `DEVNULL`; the in-process subprocess
  mock asserts this and confirms no output buffer is requested. Focused
  exporter/alert tests pass 24/24; full DataForge suite passes 286/286. The
  trainer was not launched.
- DATA-17 temporary label-file handling: the mocked trainer verifies the CSV
  is created with owner-only `0600` permissions and contains only
  `event_date`, `revenue_cents`, and `currency_code`. Both success and a
  non-zero trainer exit leave no temp input behind. Focused exporter/alert
  tests pass 19/19; this is synthetic filesystem/process-mock evidence, not a
  live Mage subprocess run. Full DataForge suite passes 286/286.
- G09 audit failure artifact retention: the local shell-stub regression now
  injects a non-zero JSON audit for the dbt manifest and a non-zero CycloneDX
  scan for the ML manifest. It verifies all three JSON reports are preserved,
  all three SBOMs are enriched, the failure appears in the step summary, and
  the job step exits non-zero. This is local shell-stub evidence, not a hosted
  Actions run or live advisory-feed scan. Full DataForge suite passes 286/286.
- DATA-02/04 v1 currency normalization: CDC consumer now uses the same USD
  default for the mixed-currency booking check and canonical upsert. Without
  this, a valid schema-v1 update with no currency field compared existing USD
  state against SQL NULL and was falsely quarantined as mixed currency. An
  in-process consumer regressions verify the check and upsert both receive
  USD, that an existing USD booking is accepted, and that an existing EUR
  booking remains quarantined. Focused schema/consumer tests pass 2/2; this
  does not replace the live Kafka/CDC quality E2E. Full DataForge suite passes
  288/288.
- DATA-02 late update after delete: added an in-process synthetic CDC sequence
  with a delete at partition 3/offset 20 followed by an older update at
  partition 3/offset 19. The test verifies the delete upsert carries
  `is_deleted=true`, the late update carries false, and the canonical upsert
  predicate only accepts a strictly newer offset in the same partition. This
  checks the consumer SQL contract with a mock cursor; it does not execute
  PostgreSQL or Kafka and does not establish ordering across partitions. Full
  DataForge suite passes 289/289.
- G09 local tooling recheck: `actionlint .github/workflows/ci.yml`, `yamllint`
  for the workflow and dbt YAML, `.venv/bin/python -m pip check`, and
  `git diff --check` pass. A local gitleaks scan against the existing baseline
  reports zero new findings. No hosted CI was triggered and no packages were
  downloaded or installed.
- DATA-17 UTC label cutoff: reproduced an as-of boundary bug where
  `2026-12-21T00:30:00+02:00` was treated as calendar date 2026-12-21 even
  though it is 2026-12-20 in UTC, allowing a future daily label into eligibility.
  The gate now converts aware datetime cutoffs to UTC before comparing dates,
  and rejects naive datetime cutoffs; date-only cutoffs remain supported. Unit
  regressions cover both sides of the UTC boundary and naive values. Full
  DataForge suite passes 289/289. This is in-process synthetic validation;
  no Mage schedule, database, trainer or approval service was run.
- DATA-18 ambiguous runtime column attribution: successful multi-table queries
  previously recorded an unqualified column against a synthetic `unknown`
  source, which could be mistaken for provenance. Runtime capture now omits
  unqualified references when more than one source table is present, while
  retaining explicitly qualified alias references. Synthetic join tests verify
  that qualified source columns remain visible and ambiguous `booking_id` is
  omitted. Full DataForge suite passes 290/290. This does not make runtime
  lineage complete: ambiguous columns are intentionally absent, and live DB
  capture/access review remain unverified.
- G06 advisory-feed recheck: the installed `pip-audit 2.10.1` queried the
  advisory service at 2026-12-22 06:51 UTC and reported 278 findings across 13
  installed packages (one more Pillow advisory than the 00:28 UTC report).
  The JSON is `/tmp/dataforge-pip-audit-current.json`, outside the repository.
  No packages were installed and no dependency pins were changed; the existing
  Mage 0.9.81 compatibility constraints remain unresolved. The security gate
  stays open.
- G08 in-process forecast feature resource sample: added
  `scripts/benchmark_forecast_features_inprocess.py` and ran 30 synthetic
  rounds each at 10k and 50k daily rows on macOS arm64/Python 3.12.13. Combined
  frame validation and feature construction measured p50/p95 36.450/37.915 ms
  and 145.439/165.881 ms; peak process RSS was 203,079,680 bytes including the
  interpreter, dependencies and input frames. Reproduction and limitations are
  in `docs/benchmarking/inprocess-forecast-features-2026-12-22.md`. This is not
  API, CDC, sustained-load or production capacity evidence; G07/G08 remain
  partial.
- DATA-16 accepted-version history: the CDC sink schema now includes
  `canonical_booking_event_versions` and an idempotent bootstrap marker. The
  first consumer startup serializes bootstrap and backfills current canonical
  rows at a fixed migration visibility boundary; newly accepted canonical
  upserts append one version in the same transaction, while stale source
  offsets append none. Online feature serving, history-backed fraud scoring
  and offline materialization now select event versions visible at their
  cutoff, then apply the shared event-time aggregation. In-process synthetic
  regressions cover correction and delete after cutoff, cross-topic/partition
  timestamp ties failing closed, online/offline query cutoff binding, history
  coverage, consumer version writes/stale suppression, and backfill SQL. Full
  DataForge suite passes 302/302; `compileall`, PostgreSQL-dialect SQLGlot
  parse of both version-reader queries, and `git diff --check` pass. No DB
  migration or live E2E ran. Backfill cannot reconstruct corrections/deletes
  before migration; live database behavior and performance remain unverified.
- DATA-16 offline materialization: shared-cutoff feature builds now select
  accepted versions once and group the result by booking, instead of rescanning
  all versions once per booking. A synthetic in-process regression asserts one
  selector call for three bookings at the same cutoff. Focused feature dataset
  tests pass 17/17; full DataForge suite passes 303/303. `compileall` and
  `git diff --check` pass. Distinct per-booking cutoffs still require one
  version-selection pass per distinct cutoff; large-scale runtime has not been
  benchmarked.
- DATA-17 candidate subprocess environment: candidate training now receives an
  allowlisted environment containing runtime essentials and the configured
  MLflow tracking URI, rather than inheriting unrelated Mage process values.
  In-process regression injects synthetic DataForge, database, AWS and GitHub
  secrets and confirms none reach the trainer. Focused retraining exporter
  tests pass 13/13; full DataForge suite passes 303/303. `compileall` and
  `git diff --check` pass. No trainer process, Mage schedule or MLflow server
  was started.
- DATA-20 duplicate source-position integrity: when `(topic, partition,
  offset)` already exists, the CDC consumer now compares stored key, envelope
  and operation using PostgreSQL JSONB equality. An identical replay remains a
  no-op; a changed payload is durably quarantined as
  `source_position_payload_mismatch` and does not copy the new envelope into
  quarantine. Synthetic in-process tests cover both cases and assert the
  quarantine transaction completes before Kafka offset commit. CDC/aggregation
  tests pass 37/37; full DataForge suite passes 304/304. `compileall` and
  `git diff --check` pass; SQLGlot parses the duplicate-comparison statement
  with PostgreSQL dialect. No PostgreSQL, Kafka or Mage process was run, so
  database JSONB behavior and live offset semantics remain unverified.
- DATA-19 V2 environment check: the local `.venv` has no PySpark module and
  `spark-submit` is absent from `PATH`. Batch/stream parity and checkpoint
  restore therefore remain NOT_RUN; no package was installed and no substitute
  implementation is presented as Spark evidence.
- DATA-22 V2 analytics request contract: 56 in-process request-validation
  tests pass, covering bound SQL filters, signed dataset/filter-scoped keyset
  cursors, snapshot conflict, timeout sanitization, authorization-before-query,
  unknown dataset denial and bounded query parsing. These tests use mocks and
  do not prove actual Gold rows or dashboard rendering. Current warehouse
  models have no tenant key, so V2 tenant-isolation acceptance remains open;
  caller-provided tenant filters are rejected rather than treated as identity.
- DATA-23 V2 model promotion API: added authenticated
  `POST /v1/models/{model}/promote`. It requires a dedicated admin token and
  server-configured approver identity; accepts a run ID, expected champion
  alias and SHA-256 reference to the exact candidate manifest; resolves only a
  unique pending candidate inside the artifacts directory; and reports digest
  or alias revision conflicts without success. Promotion rechecks the manifest
  bytes and persists the accepted report reference in the promoted manifest
  and audit record. The candidate-only Mage exporter returns the manifest
  SHA-256 reference with its pending-candidate result, so an operator can pass
  the exact digest into the approval request without recomputing or guessing
  it. Promotion also rechecks the candidate after reading the prior serving
  manifest and preserves the originally hashed bytes for compensation, so a
  candidate changed in that interval fails before registry mutation. Synthetic
  WSGI tests cover auth, missing approver config,
  rejection of the analytics token as an admin credential, invalid request,
  escaped/ambiguous candidate paths, digest mismatch, alias conflict and
  successful delegation and unknown compensation; registry-gate tests cover
  digest mismatch before MLflow access, manifest change during registry reads,
  and successful reference propagation. Focused exporter/API/gate tests pass
  48/48; full DataForge suite passes 316/316. `scripts/e2e_forecast_retraining.py`
  now also drives the HTTP promotion route through WSGI against a disposable
  SQLite MLflow tracking/registry store: temporal candidate beats baseline,
  missing approval leaves champion absent, a failed metric gate leaves it
  absent; unauthenticated and invalid-admin requests both return 401 without
  creating the champion; and the authenticated digest-bound request promotes
  version 1 and writes one audit event. The run passed with HTTP 200 for the
  authorized request. `compileall` and
  `git diff --check` pass. This is a synthetic, single-process test against a
  temporary local registry that is removed on exit; it does not verify a
  shared or production MLflow deployment. The approver identity is server
  configuration, not an external identity provider or two-person approval
  workflow.
- G09 DataForge local CI-equivalent recheck: `actionlint
  .github/workflows/ci.yml`, `yamllint -s .github/workflows/ci.yml
  dbt/models/lineage.yml dbt/models/sources.yml`, the workflow's exact
  `compileall` target set, and `.venv/bin/python -m pip check` all pass; the
  unit suite passes 324/324 on the latest local recheck. Hosted CI was not
  triggered. The workflow's
  pip-audit steps were not rerun because they query the vulnerability feed;
  the previously recorded advisory findings remain open and this local check
  does not close dependency security acceptance.
- G06 SBOM license-provenance hardening: `scripts/enrich_cyclonedx_purls.py`
  now copies installed license metadata only when the installed distribution
  version exactly matches the SBOM component. A synthetic mismatched-version
  test verifies license data is omitted. Seven SBOM tests and the full 316-test
  DataForge suite pass; `compileall` and `git diff --check` pass. The checked-in
  SBOM was not rewritten: 190/230 component versions are absent or mismatched
  in the current `.venv`, and none of its 52 license-missing components has a
  matching installed version. This closes a provenance bug in enrichment, not
  the outstanding license coverage, vulnerability remediation, or fresh-SBOM
  gates.
- DATA-18 runtime SQL lineage now preserves explicit catalog/schema qualifiers
  in source identifiers while keeping existing unqualified table identifiers
  stable. Runtime parsing uses SQLGlot scopes to trace CTE and subquery output
  references back to physical table columns, including both physical branches
  of a UNION, and omits unqualified columns when multiple sources make
  attribution ambiguous. Regressions keep the underlying
  `booking_facts.amount_cents` dependency without claiming a computed
  CTE/subquery output as a source column. Tests cover alias resolution for
  `analytics.booking_facts`, CTEs, subqueries, UNION branches and nested CTE /
  subquery alias chains; a recursive CTE regression terminates and contains
  only physical `nodes` dependencies. A forced mid-traversal failure discards
  the partial observations while allowing the SQL query to execute. VALUES and
  table-function aliases are also omitted as virtual sources. Quoted
  PostgreSQL identifiers preserve their case (`"Warehouse"."Facts"."Amount"`)
  while unquoted identifiers continue to normalize. Module tests pass 37/37
  and the full suite passes 324/324. `compileall` and
  `git diff --check` pass.
  Runtime metadata remains source-column access observations rather than
  complete output-expression lineage, and no live warehouse capture was run.
- DATA-19/24 read-only local readiness recheck: `docker image ls` showed the
  existing DataForge Kafka and Connect images but no DataForge analytics/model
  serving image; no image was built or started. `kubectl`, `kind` and `helm`
  clients exist, while `spark-submit` and the `.venv` PySpark module are absent.
  No Kubernetes context was queried or contacted. Real Spark parity/checkpoint
  restore and authorized inference rollout/rollback remain NOT_RUN; no runtime
  or Docker resource was created or changed.
- DATA-04 clean-window quarantine threshold regression: the in-process quality
  gate previously failed a fully reconciled window with zero rejects whenever
  `DATAFORGE_MIN_QUARANTINES` was positive. The acceptance contract requires
  invalid fixtures to be quarantined; it does not require every clean window
  to invent a reject. The gate now applies the configured floor only when at
  least one quarantine exists, while still checking coordinate uniqueness,
  reason totals and the positive threshold configuration. Tests cover a clean
  zero-quarantine pass and a nonzero count below the configured floor failing.
  `.venv/bin/python -m unittest tests.test_cdc_quality_gate -v` passes 13/13;
  `.venv/bin/python -m unittest discover -s tests -q` passes 326/326;
  targeted `compileall` and `git diff --check` pass. This is synthetic/in-process
  gate logic evidence; no live CDC E2E was rerun and broader DATA-04 acceptance
  still depends on the separately recorded live source/sink evidence.
- DATA-16/daily forecast current-state cutoff guard: the optional daily revenue
  loader reads mutable `canonical_booking_events`, so an event-time filter
  alone could return a later corrected or deleted state for an earlier
  forecast cutoff. It now checks the table's latest `updated_at` and rejects a
  cutoff earlier than that mutation boundary before reading rows. An absent
  boundary permits an empty current-state snapshot; a malformed/naive boundary
  fails closed. Synthetic loader tests verify current cutoff succeeds,
  historical cutoff is rejected without the aggregation query, and malformed
  boundary is rejected. `.venv/bin/python -m unittest
  tests.test_daily_forecast_features -v` passes 23/23. This does not make the
  mutable table historical PIT capable: later corrections/deletes can still
  make the guard reject origins, and `booking-history-v1` remains deliberately
  separate from daily forecast training until canonical origin/label contracts
  and training parity evidence exist.
- The same daily loader now pins the mutation-boundary check and canonical row
  scan to a read-only PostgreSQL `REPEATABLE READ` snapshot. This prevents a
  concurrent correction committed between two separate SELECTs from passing
  the cutoff guard and then appearing in the aggregate. The synthetic loader
  tests assert the isolation mode for current, rejected-historical and invalid
  boundary paths; daily feature tests pass 23/23. No concurrent DB E2E was run,
  so this verifies query contract setup rather than production concurrency or
  historical PIT capability.
- Daily revenue aggregation now rejects a single amount above PostgreSQL
  `bigint` and detects a per-day/per-currency sum that would overflow that
  storage range before returning a feature row. Synthetic tests cover both
  input overflow and aggregate overflow. `.venv/bin/python -m unittest
  tests.test_daily_forecast_features -q` passes 24/24. This enforces numeric
  representability; it does not change forecast target or cancellation policy.
- DATA-03/05 source-partition ordering ambiguity: canonical upsert previously
  used source offsets for ordering only when the existing event and incoming
  event shared a Kafka partition; a same-ID event from a new partition could
  therefore become a silent no-op. After a conditional upsert affects no row,
  the consumer now checks the retained canonical source partition and writes a
  payload-free `source_partition_order_ambiguous` quarantine if the event ID
  moved partitions. In-process CDC/aggregation tests pass 38/38, including the
  new cross-partition case, which asserts quarantine persistence precedes the
  Kafka offset commit; `compileall` and `git diff --check` pass. No live
  PostgreSQL/Kafka test was run. This fails closed and does not repair the
  event: operator reconciliation/replay is still needed, and concurrent live
  partition-migration behavior remains unverified.
- Unresolved CDC conditional-upsert result: if an upsert reports no affected
  row but the follow-up lookup cannot find the event, the consumer now raises
  `canonical_source_position_conflict_unresolved`. This aborts the sink
  transaction and prevents Kafka offset acknowledgement instead of silently
  accepting an unexplained state. In-process coverage asserts the exception
  and no offset commit. Focused CDC/aggregation tests pass 39/39; live database
  concurrency and deletion behavior remain unverified.
- G06 cached Trivy recheck (2026-12-22 16:30 +07): ran the existing Trivy 0.74.0
  with `--skip-db-update --skip-java-db-update` against `SBOM.cdx.json`,
  without network refresh. The local vulnerability DB was updated 2026-12-20
  and past its 2026-12-21 next-update time. It reported 178 vulnerability
  matches (6 critical, 73 high, 73 medium, 26 low) and 178 license findings
  (5 high, 3 medium, 163 low, 7 unknown severity). Report is in `/tmp/` and is
  not committed. This reproduces the old cached result only; it confirms
  unresolved G06 findings and provides no current advisory or compliance pass.
- G06 exact-version license provenance recheck (2026-12-22 16:34 +07): read-only
  `importlib.metadata` inspection found all 230 current `.venv` distribution
  versions exactly match the SBOM components. This supersedes an earlier
  snapshot that said 190 components were absent/mismatched; environment state
  has since changed. Of the 52 components with no SBOM license entry, 29 have
  empty/`UNKNOWN` metadata and 23 expose full license text plus a local license
  file. Applying the existing enrichment helper to an in-memory copy still
  added zero licenses because it deliberately does not infer SPDX from full
  text. No SBOM file was changed. This corrects package-version provenance but
  does not close license review or G06.
- G06 live pip-audit recheck (2026-12-22 16:36 +07): existing `pip-audit 2.10.1`
  queried its advisory feed against the installed Python 3.12 packages and
  exited 1 with 278 findings across 13/230 distributions. Counts are aiohttp
  87, cryptography 11, jupyter-server 13, notebook 1, paramiko 2, pillow 70,
  pip 12, pyjwt 17, requests 6, setuptools 5, starlette 14, tornado 29 and
  werkzeug 11. Pillow increased by one versus the prior online scan; no package
  version changed. Raw JSON is `/tmp/dataforge-pip-audit-2026-12-22T1636.json`
  and is not committed. No packages were installed or changed; G06 remains open.
  Read-only installed metadata confirms Mage 0.9.81 exactly pins aiohttp,
  cryptography, Pillow, PyJWT, jupyter-server, paramiko, setuptools, tornado
  and Werkzeug at affected versions; `requests~=2.31.0` excludes its listed
  fixes. FastAPI 0.115.12 excludes Starlette's first listed fix 0.47.2.
  Several other package candidates still require a clean resolver/runtime test.
  A constraint matrix is recorded in `docs/security/pip-audit-2026-12-21.md`;
  no override or compatibility claim was made.
- DATA-17/23 local promotion E2E rerun (2026-12-22 16:38 +07):
  `.venv/bin/python scripts/e2e_forecast_retraining.py` exited 0 with
  `result=PASS`. It used the checked-in synthetic daily revenue fixture (210
  rows), a disposable temporary SQLite MLflow tracking/registry database, and
  direct in-process WSGI calls. Candidate WAPE was 0.0041089 against seasonal
  naive 0.0292378. Missing approval and a candidate tied with baseline left
  champion absent; unauthenticated and invalid-admin requests returned 401 and
  left it absent. The configured synthetic admin approval returned 200,
  promoted candidate version 1, recorded one audit event, and the champion
  alias matched. Temporary artifacts were removed by `TemporaryDirectory`.
  This verifies the local synthetic approval/promotion path only; Mage schedule,
  external identity, shared/production registry and real labeled history remain
  unverified.
- DATA-23 export manifest boundary: `export_forecast_release.py` now validates
  the exact forecast model name/version, constrained run ID, feature order and
  version, canonical observed date, valid next index, and nonempty tracking URI
  before constructing an MLflow client or looking up the champion. Mock-only
  tests cover eight malformed fields and prove no registry lookup or bundle
  creation occurs. `tests.test_forecast_release_export` and
  `tests.test_forecast_deployment` pass 9/9; compile and `git diff --check`
  pass. This does not validate a live registry or deployment.
- DATA-24 rendered deployment security contract: the existing synthetic render
  test now asserts the pod disables service-account token mounting, runs as
  non-root with RuntimeDefault seccomp, drops all capabilities, disallows
  privilege escalation, uses a read-only root filesystem and model mount, and
  takes its prediction token from a Secret reference rather than an inline
  value. Service remains ClusterIP. This verifies rendered YAML only; it does
  not establish cluster admission, runtime enforcement, or secret provisioning.
- DATA-24 inference startup contract: `infra/forecast/server.py` now validates
  bundle digest, exact positive integer model version, constrained run ID,
  identity, feature order/version, next index, finite numeric coefficients,
  and canonical observation date before marking the model ready. Synthetic
  file-based unit tests cover valid identity, digest mismatch and seven
  malformed contracts. They call `load()` directly; no socket or server was
  opened, so readiness behavior inside Kubernetes remains unverified.
- Latest local verification after DATA-23/24 and G06 fail-closed hardening:
  `.venv/bin/python -m unittest discover -s tests -q` passes **389/389**;
  `compileall`, `.venv/bin/python -m pip check`, `actionlint`, `yamllint`, and
  `git diff --check` pass. Warnings from installed Pydantic/MLflow packages
  remain non-failing. No Docker, cluster, socket, registry service, remote CI,
  or deployment action was used.
- G07 in-process forecast feature benchmark (2026-12-22):
  `.venv/bin/python scripts/benchmark_forecast_features_inprocess.py` completed
  30 measured rounds after three warmups for each synthetic size on macOS
  27.3 arm64, Python 3.12.13, pandas 2.3.3 and NumPy 1.26.4. For 10,000 input
  rows/9,986 output features, p50 was 40.497 ms, p95 48.341 ms and median
  throughput 246,933.8 input rows/s. For 50,000/49,986 rows, p50 was
  149.921 ms, p95 174.817 ms and median throughput 333,509.5 input rows/s.
  Peak process RSS for the complete command was 191,610,880 bytes. This covers
  in-process frame validation and feature construction only; it excludes DB,
  broker, MLflow, HTTP, container overhead and cold-start cost. No matched
  upstream baseline, CPU profile or cost comparison was collected, so G07
  remains partial.
  A later [CPU-time follow-up](g07-forecast-feature-cpu-20261227.md) records
  process CPU time on the same synthetic feature workload; matched upstream
  and production capacity comparisons remain open.
- G09 workflow action pinning: `.github/workflows/ci.yml` now references
  actions/checkout v4.2.2 at `11bd71901bbe5b1630ceea73d27597364c9af683`,
  actions/setup-python v5.6.0 at `a26af69be951a213d495a4c3e4e4022e16d87065`,
  and actions/upload-artifact v4.6.2 at
  `ea165f8d65b6e75b540449e92b4886f43607fa02`. Each tag was resolved read-only
  with `git ls-remote`; GitHub release pages show the corresponding commit
  prefixes as verified signatures. `tests.test_ci_workflow_contract` passes
  3/3, and `actionlint`, `yamllint`, and `git diff --check` pass. No hosted
  workflow was triggered; G09 hosted CI evidence remains unavailable.
- DATA-24 base image immutability: `infra/forecast/Dockerfile` now pins
  `python:3.12-slim` to OCI index `sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14`.
  Read-only metadata from the official [Docker Hub Library Python tag API](https://hub.docker.com/v2/repositories/library/python/tags/3.12-slim)
  identifies that digest as an OCI image index with an active linux/arm64
  manifest. A local contract test rejects unpinned `FROM` lines. No image was
  pulled or built; digest provenance is registry metadata only, and DATA-24
  build/runtime acceptance remains unverified.
- Acceptance-doc cross-check: `.venv/bin/python -m unittest
  tests.test_retraining_gate tests.test_model_promotion_api
  tests.test_forecast_server_load tests.test_forecast_deployment
  tests.test_ci_workflow_contract -q` passes **48/48**. These focused
  in-process/mock tests support the revised DATA-23/24/G09 status notes; they
  do not verify external operator identity, hosted CI or cluster runtime.
- DATA-24 local container evidence (commit `4986ab71`, 2026-12-22 20:09 +07):
  `docs/validation/data-24-serving.md` records a local build of the pinned
  forecast image with `docker build --network=none` and a run of
  `scripts.e2e_forecast_rollback` with `DATAFORGE_TEST_LOCAL_IMAGE` set. The
  container check covers two approved versions and bad-digest cases with four
  disposable containers; the source applies CPU/memory/PID bounds, loopback-only
  port binding, read-only mount/root, dropped capabilities and no-new-privileges,
  then removes each validated container ID in `finally`. This is historical
  local Docker evidence only. The current session did not rerun it, inspect live
  Docker state, or apply a Kubernetes manifest; cluster acceptance remains open.
- G06 SBOM license fallback verification (2026-12-22 20:15 +07):
  `.venv/bin/python -m unittest tests.test_sbom_purl_enrichment -v` passes
  11/11 and the full in-process suite
  `.venv/bin/python -m unittest discover -s tests` passes 389/389 under the
  pinned project Python 3.12.13. A host-default Python 3.15.3 run produced
  dependency/runtime incompatibility failures and is not project verification.
  `git diff --check` passes. Four SBOM package licenses remain unresolved when
  installed distribution files contain bundled or distinct grants; no SPDX
  declaration is guessed, so G06 remains open.
