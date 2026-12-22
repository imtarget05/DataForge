# DataForge runtime privacy and migration checks

## Changes covered

- Forecast retraining passes its resolved analytics token through a copied
  worker environment. It does not write the token or URL into the Mage worker's
  process-wide `os.environ`.
- Mage CDC and forecast exporters report subprocess exit codes without placing
  stderr in raised errors. Retraining alert requests remain authenticated and
  redact the original exception text.
- Pipeline-run failure diagnostics persist a bounded `failure_kind`. Schema
  changes for existing ledgers are applied by the explicit migration rather
  than by an `ALTER TABLE` on every API request.
- Scheduled forecast retraining checks that exactly one new candidate manifest
  was created and that it remains `pending_approval`; a promoted manifest is
  rejected by an in-process contract test.
- A temporary SQLite test verifies that erasing monitoring observations for one
  model version preserves observations for other versions.
- Artifact-restore helper tests use only temporary synthetic files/SQLite
  databases. They verify file hashes, table counts, unchanged source bytes and
  a sanitized integrity failure for a corrupt database; the live artifact
  store and recovery rehearsal were not accessed.
- G03 cleanup identity tests remain mock-only. They cover absent container or
  network IDs and absent container, volume or network run labels, requiring
  cleanup to fail closed without a Docker remove call.
- The CDC source/sink quality gate now requires a positive integer minimum
  quarantine count. Zero, negative, and malformed settings fail before either
  source or warehouse database connection; pure gate tests also reject a
  non-positive count.
- Batch and Kafka CDC validators now reject `amount_cents` above PostgreSQL's
  signed `bigint` maximum as `amount_out_of_range`; both versioned JSON schemas
  state the same upper bound. Synthetic tests cover the maximum accepted value
  and the first rejected value without writing to a database.
- Batch CSV ingestion now reads event and booking IDs as text so numeric-only
  identifiers are not silently inferred as numbers. The validator rejects
  non-string or unhashable contract values with stable reasons rather than
  raising during missing-value or currency-group checks; temporary CSV and
  in-memory DataFrame tests cover both paths.
- The CDC mart transformer now checks amount and per-booking source-event
  counts against the destination `bigint` and `integer` limits before casting.
  It also requires a non-empty string `booking_id`, matching the CDC event
  schema rather than silently accepting numeric IDs via string conversion.
  The exporter checks incoming aggregates and validates final full/incremental
  Gold aggregate rows before the Gold upsert, including totals combined with
  existing fact rows. Synthetic contract tests cover the boundaries and
  fail-before-connect behavior without a database.
- The CDC replay loader now requires canonical `YYYY-MM-DD` bounds and a
  non-reversed window no longer than 366 days, matching the authenticated API;
  malformed, alternate ISO forms, and oversized windows fail before database
  access in a mocked-connection test.
- Offline `booking-history-v1` materialization rejects non-datetime, naive, or
  missing per-booking cutoffs with a stable contract error. Point-in-time,
  tombstone, currency, and online aggregation parity remain covered with
  synthetic in-process data.
- Declared lineage fallback returns explicit `owner=unassigned` and
  `retention=unspecified` when the static graph has no approved values, rather
  than omitting the governance fields. Empty or non-string manifest values use
  the same defaults. Synthetic tests verify this without a dbt runtime.
- Runtime SQL column metadata is recorded only after cursor execution succeeds;
  raw SQL text is not retained in the in-memory lineage ledger. Fake-cursor
  tests cover success and failure without a database.
- The in-memory runtime lineage ledger is bounded to 64 dataset keys and 128
  recent observations per dataset; synthetic tests exercise both per-dataset
  pruning and global key eviction.
- The lineage API flags `SELECT *` and qualified wildcard projections while
  excluding `COUNT(*)`; synthetic SQL fixtures verify the distinction so
  consumers can identify incomplete column-level lineage.
- The authenticated lineage endpoint rejects duplicate `dataset_id` query
  parameters with HTTP 400 rather than silently selecting the first value; a
  WSGI fixture verifies this without starting a server.
- Column classifications are trimmed and case-normalized before sensitive
  output/dependency filtering. Synthetic manifest coverage confirms mixed-case
  `Restricted` and whitespace-padded `PII` remain suppressed.
- Static lineage omits an unqualified join column when multiple physical
  inputs declare that column; it no longer selects an arbitrary schema match.
  Duplicate output resources and duplicate source table names are also
  rejected as ambiguous. Synthetic multi-source and duplicate-resource
  manifest tests cover the resolver cases.
- Forecast promotion remains pending when a candidate beats the baseline but
  the approver identity is missing or blank; no promotion lock or serving
  manifest is created in the synthetic contract test.
- The daily forecast trainer was run end-to-end against the checked-in
  synthetic daily fixture with MLflow tracking in a temporary local SQLite
  database. It created one `pending_approval` candidate, retained the
  chronological train/holdout boundary (`2025-06-19` / `2025-06-20`), and
  scored WAPE `0.02924` for the seasonal-naive baseline versus `0.00411` for
  the candidate. Temporary tracking and model artifacts were removed with the
  temporary directory. This does not verify canonical database ingestion,
  scheduler execution, or production forecast quality.
- A missing database-training cutoff now resolves to an aware UTC `now`, as
  the CLI help promises. A mocked PostgreSQL cursor checks the parameterized
  cutoff without opening a database connection. The loader query reads the
  warehouse's `canonical_booking_events` table and excludes tombstones; the
  query contract is covered locally, but has not been exercised against a
  live warehouse.
- The scheduled retraining exporter rejects zero or multiple newly written
  candidate manifests; synthetic subprocess fixtures verify exact-one
  candidate selection without invoking Mage or MLflow.
- Malformed, non-object, or unknown-status drift responses fail before the
  trainer subprocess starts. Stable/drift status must agree with finite PSI and
  positive threshold values; synthetic response fixtures cover invalid and
  valid skip statuses without a service.
- Approver audit identities reject Unicode C0/C1 control characters before a
  promotion lock is acquired; synthetic approvals verify no serving manifest
  or lock is created.
- On 2026-12-21, the SBOM enrichment CLI was run against a temporary copy of
  the checked-in SBOM using the existing `.venv`; output was byte-structure
  equivalent after JSON parsing (230 components, 230 PURLs, 178 license
  declarations). The repository SBOM was not modified by this check.
- CI artifact upload steps are conditional on each report file existing, so an
  audit/SBOM generation failure remains the primary failure instead of being
  followed by a missing-file upload error. The workflow contract test asserts
  these conditions; actionlint validates the local workflow syntax.
- Gitleaks 8.30.1 scanned the current working tree with full redaction. Its
  initial three `generic-api-key` matches were in bundled Jupyter JavaScript
  under `.venv`. Sanitized context shows the matches are `FourKeyMap=class`
  declarations/exports, not credential values. A repeat scan using only those
  fingerprints as baseline found zero new matches; a separate local Git-history
  scan found zero matches. `.venv/` is ignored by Git so installed environment
  files cannot be accidentally included in a source change; the environment
  itself was kept.
- Gitleaks 8.30.1 was rerun against the current working tree on 2026-12-21
  using the prior sanitized fingerprint baseline; it found zero new matches.
  A separate Git-history scan also found zero matches. The two redacted report
  files are under `/tmp/dataforge-gitleaks-*-2026-12-21-1658Z.json`.

## Local evidence

Commands run in the DataForge repository on 2026-12-21:

```sh
.venv/bin/python -m unittest discover -s tests -q
.venv/bin/python -m compileall -q analytics_server.py booking_feature_dataset.py daily_forecast_features.py retraining.py train_forecast.py train_fraud_model.py scripts data_exporters data_loaders infra transformers tests
yamllint -s .github/workflows/ci.yml dbt/models/sources.yml dbt/models/lineage.yml
actionlint .github/workflows/ci.yml
git diff --check
gitleaks dir --baseline-path /tmp/dataforge-gitleaks-2026-12-21.json --redact=100 --no-banner --exit-code 0 --timeout 120 --log-level error --report-format json --report-path /tmp/dataforge-gitleaks-new-2026-12-21.json .
gitleaks git --redact=100 --no-banner --exit-code 0 --timeout 120 --log-level error --report-format json --report-path /tmp/dataforge-gitleaks-history-2026-12-21.json .
```

Result: **163 tests passed**; all listed static checks and whitespace checks
passed. The tests use synthetic inputs, mocks and temporary directories. They
do not connect to PostgreSQL/Kafka, invoke Mage, or alter existing monitoring
artifacts.

An additional local forecast training smoke check used the synthetic fixture
and a temporary MLflow SQLite store; it registered only a local pending
candidate and removed its temporary state on exit.

## Limits

- Monitoring erasure is tested for an explicit model version. An automatic
  retention period and backup-verified cleanup policy are not configured; no
  retention period is inferred from dbt metadata.
- The pipeline migration is contract-tested with a mocked connection, not
  applied to a warehouse. Rollback against a real schema remains unverified.
- A fresh online `pip-audit` query stalled at the advisory service and was
  stopped. The earlier dependency report remains the last completed scan;
  dependency remediation and a fresh SBOM comparison remain open.
- No scheduler firing, warehouse/dbt runtime, production trace, or production
  RTO/RPO is claimed by these checks.
