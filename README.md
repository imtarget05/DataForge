# DataForge — Real-time Data & MLOps Platform

[Try the DataForge reconciliation slice](https://dataforge-lab-tan.pages.dev/) · Live Pages API and D1 database with synthetic transactions. The private Mage/Kafka/PostgreSQL platform runs separately.

The [public API and browser evidence](docs/validation/edge-demo-d1.md) verifies late-event reconciliation, replay, persistence, CSV and mobile behavior. The [no-cost hosting decision](docs/NO_COST_HOSTING_DECISION.md) records why this URL is not a deployed Mage/CDC stack.

[Candidate source walkthrough](docs/G12_WALKTHROUGH.md) lists the code paths, tests and debugging exercises required for personal G12 sign-off.

This public source snapshot excludes private history and raw local execution logs. Evidence notes refer to local development revisions. Use only synthetic data and replace example credentials before running services.

## Data engineering case study

The differentiated engineering case is **replay-safe booking CDC with batch
parity and currency-grain Gold**, not a generic streaming demo. The [case
study](docs/CASE_STUDY.md) summarizes its architecture, decisions, evidence,
and limits; the [interview guide](docs/INTERVIEW.md) and
[handoff](docs/HANDOFF.md) record reproducible checks and current contribution
scope.

DataForge extends Mage OSS for reproducible transport and commerce analytics. Its local extensions cover batch and CDC quality gates, booking-grain facts and currency-safe Gold marts, authenticated BI, forecast tracking/serving/rollback, a versioned booking-history feature endpoint, explainable fraud-risk baseline and declared lineage API. Synthetic data is used; the forecast and fraud flows do not establish production model quality.

A separate [synthetic portfolio star-schema builder](docs/validation/data-warehouse-portfolio-marts.md)
models order-line sales, customers, products, inventory snapshots and daily
demand from dedicated fixtures. Run `python3 scripts/build_portfolio_marts.py
--output-dir /private/tmp/dataforge-portfolio-marts` to inspect its CSV output.
The booking CDC source does not contain these fields. A separate Mage graph
publishes versioned snapshots to `dataforge_portfolio`, and the authenticated
BI dashboard exposes those current views when published. The pipeline is
verified with synthetic fixtures; it is not connected to real CommerceX
order-line data.

The [Spark CDC parity drill](docs/validation/data-19-spark.md) exercises the
private Kafka/PostgreSQL path separately from the public D1 demo. A current
four-partition synthetic run reconciled USD/EUR late updates, delete,
tombstone, malformed JSON and cross-partition ambiguity through batch,
available-now stream and Mage Gold. It is a correctness fixture, not a
production throughput claim.

The [isolated Debezium drill](docs/validation/data-20-debezium.md) creates a
disposable synthetic source database and connector, checks fresh snapshot/WAL
delivery through Spark, and verifies checkpoint replay and Mage Gold without
reading the shared source history. An unexpected source column is quarantined
while published Gold remains unchanged. A private
[`cdc_schema_alert.py`](scripts/cdc_schema_alert.py) one-shot monitor emits a
payload-free, retryable alert for new schema quarantine coordinates; external
on-call routing is not configured.

## Local run

Requires Python 3.12 and Mage AI 0.9.81:

```sh
python -m pip install -r requirements.txt
mage run . transport_revenue --test
cat artifacts/gold_daily_revenue.csv
```

The historical Mage 0.9.81 Python 3.12 audit reported 278 vulnerability
records across 13 packages on 2026-12-22. Its report is
`/tmp/dataforge-pip-audit-2026-12-22T1636.json`, outside the repository.

The 2026-12-26 audit of the existing temporary core verification environment
found 264 findings across 12 packages, four without a fix version in the
advisory response. A separate ML review environment found one Pillow 13.0.0
advisory. Their reports and environment limits are recorded in the
[local CI and security recheck](docs/validation/ci-ml-lifecycle-contract.md);
`/tmp/dataforge-pip-audit-current.json` is the ML review report, not the core
report. No compatibility-tested remediation is recorded, so the DataForge
dependency-security gate remains open. Audit the selected environment with
`pip-audit --path .venv/lib/python3.12/site-packages --format=json`; the feed
and counts can change.

`SBOM.cdx.json` is the CycloneDX inventory generated from the earlier local
installed environment (230 components, each with a canonical PyPI PURL); CI
regenerates from `requirements.txt` and enriches PURLs before upload. Compare
artifacts to identify resolver drift. Trivy can now resolve the Python package
identities in this SBOM; see the dated local scan evidence in
`docs/security/sbom-purl-validation-2026-12-21.md`.

For the local PostgreSQL event-ledger and Gold mart path, install the pinned adapter and pass the connection through the environment:

```sh
python -m pip install -r requirements.txt
DATAFORGE_DATABASE_URL='postgresql://user:password@127.0.0.1:5432/warehouse' mage run . transport_revenue --test
```

The loader idempotently inserts source IDs into `booking_event_cdc` and reads the canonical event ledger. Events carry integer minor amounts and an explicit `USD` or `EUR` currency. Mixed currencies on one booking are rejected; the exporter stores currency on each booking fact and groups Gold by `(event_date,currency_code)`, so BI and dbt never sum currencies together. `scripts/migrate_currency_contract.py` applies additive changes to existing local source/warehouse databases. `DATAFORGE_DATABASE_URL` should be supplied through a secret manager or local ignored environment file outside committed shell history in shared environments. Run `DATAFORGE_DATABASE_URL=... python scripts/e2e_mart_reconciliation.py` after the Mage pipeline to verify uniqueness, per-currency fact-to-Gold reconciliation and date dimension references.

Batch ingestion defaults to the checked-in synthetic fixture. To ingest another local CSV with the same six event columns, set `DATAFORGE_BATCH_INPUT_PATH=/absolute/path/events.csv` before running `transport_revenue`; the loader preserves numeric-looking IDs as text and applies the same validation contract. The `booking_events.csv` contract is still booking-level and does not supply product, customer or inventory facts. See [`docs/validation/data-01-batch-csv-input.md`](docs/validation/data-01-batch-csv-input.md) for local test evidence and scope limits.

The checked fixture contains two supported currencies, a duplicate event ID, and invalid currency, missing ID and malformed amount rows. Quality rejects persist idempotently in `booking_event_rejects`. The fixture produces USD and EUR daily rows independently; cancellations remove that booking's revenue and paid count within its own currency. This fixture-ledger path is separate from the WAL/Kafka path below.

## PostgreSQL WAL CDC and Kafka sink

The independent loopback stack pins PostgreSQL 16.16 with `wal_level=logical`, Apache Kafka 4.4.0, and Debezium Connect 3.8.0.Final by image digest. It uses a separate source DB and warehouse DB; host ports bind to 127.0.0.1. Local development credentials are demo-only. These pins were verified in a disposable Compose project with a live Debezium insert reaching the Kafka topic. Existing containers are not restarted by editing Compose; apply the image changes on the next planned recreation after backing up the running volumes.

```sh
docker compose -f infra/docker-compose.yml up -d
python infra/register_cdc_connector.py
DATAFORGE_CDC_SOURCE_URL='postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge' \
DATAFORGE_CDC_SINK_URL='postgresql://dataforge:dataforge_local_only@127.0.0.1:55433/dataforge_warehouse' \
python scripts/e2e_cdc_wal.py
```

The Compose profile builds local derived Kafka 4.4.0 and Debezium Connect
3.8.0 images. Kafka refreshes Alpine packages and checksum-pins updated
compression libraries; Connect refreshes Fedora packages and checksum-pins
Netty 4.1.142 and LZ4/Snappy Java 1.11.4/1.1.10.12. Rebuild with
`docker compose -f infra/docker-compose.yml build --no-cache kafka connect`
and scan both images before rollout; package repositories move over time.

Debezium snapshots and streams `public.booking_events` from the logical replication slot to `dataforge.public.booking_events`. `scripts/cdc_consumer.py` writes raw `(topic, partition, offset)` and canonical state in one PostgreSQL transaction, then commits that Kafka offset. A duplicate raw coordinate returns without applying the record again to canonical state. Quarantined invalid records commit their Kafka offset only after the raw and quarantine inserts return successfully. `REPLICA IDENTITY FULL` preserves delete values. The E2E covers insert/update/delete and injects a process exit after the sink transaction but before offset commit; replay must leave one raw event. `mage run . cdc_streaming --test` runs the bounded consumer as a Mage pipeline block.

Invalid CDC envelopes/fields are written to `cdc_quarantine_events` keyed by source topic/partition/offset in the same transaction as raw storage; the Kafka offset is acknowledged only after quarantine persists. This includes tombstones without a usable event ID, mismatched Kafka-key/row-image event IDs (checked against `before` for deletes and `after` otherwise), invalid UTF-8/JSON bytes (preserved as base64 in the raw JSON marker), JSON nested beyond 256 structural levels, JSON values that are not objects, row images with invalid shapes, changed payloads at an already-used source coordinate, and an event ID observed on a different Kafka partition where offsets cannot establish order. The latter is quarantined as `source_partition_order_ambiguous` without copying its payload into quarantine; operator reconciliation is required before canonical state can be advanced safely. Valid keyed Kafka tombstones are raw-only compaction markers. The live E2E injects missing IDs, malformed amount/time, unsupported event type, invalid currency and mixed-currency booking events and checks quarantine reasons and canonical-state exclusion; in-process tests cover malformed bytes/object/row-image shapes and partition ambiguity without connecting to Kafka or PostgreSQL.

The canonical CDC state can be rebuilt into an independent booking-grain mart with `DATAFORGE_DATABASE_URL=... mage run . cdc_revenue_mart --test`. This pipeline ranks canonical events by event time and source order, derives fact dates in UTC, keeps one current state per booking, writes `cdc_fact_booking_state` and `cdc_gold_daily_revenue`, and removes stale rows on snapshot rebuild. The transformer requires canonical date-only `YYYY-MM-DD` event dates and fails closed if the loader violates its one-current-row-per-booking contract instead of choosing a duplicate by date alone. `scripts/e2e_cdc_mart.py` runs the pipeline twice and reconciles canonical facts, currency-grain Gold, UTC date keys and replay row counts; dbt builds a separate CDC fact-to-Gold reconciliation view/test.

The proposed order-line star and Sales/Customer/Inventory/Demand marts have a separate synthetic contract in [`docs/validation/data-warehouse-portfolio-marts.md`](docs/validation/data-warehouse-portfolio-marts.md). Build the local fixture outputs with `python3 scripts/build_portfolio_marts.py --output-dir /tmp/dataforge-portfolio-marts`; this writes CSV tables locally and does not publish to PostgreSQL. A separate Mage graph and append-only publisher define the synthetic publication contract, and the authenticated BI dashboard can read its fixed current views when available. These marts are not inferred from booking CDC or verified against real CommerceX order lines.

The compose stack is a single-node local demo: it has no broker replication, authentication/TLS, or multi-node durability claim.

## Read-only analytics and dashboard

The lightweight dashboard/API reads `gold_daily_revenue` directly and returns a freshness marker. Revenue requests accept `currency_code=USD|EUR` (default USD); each response and freshness record names the selected currency. Unsupported currencies return a distinct `400 unsupported_currency` response before any database query, and duplicate `start`, `end` or `currency_code` query parameters return `400 duplicate_query_parameter` rather than silently selecting one value. Its responsive view contains date/currency filters, revenue/paid/cancelled/reject KPIs, an SVG trend chart, daily detail, and persisted batch/CDC reject reasons. The authenticated quality endpoint returns counts from `booking_event_rejects` and `cdc_quarantine_events`. The authenticated `/v1/analytics/forecast` endpoint adds the promoted revenue model's baseline/candidate WAPE. Only the repository's deterministic synthetic training fixture contributes point-level holdout rows to the actual-versus-forecast chart; pending candidates stay hidden and custom/database training points are not copied into the dashboard manifest. The chart is explicitly marked synthetic and does not prove demand forecasting or production quality. Start it on loopback with an explicit bearer token:

Revenue queries and Gold-backed demand inference use read-only repeatable-read transactions with PostgreSQL `statement_timeout` set from `DATAFORGE_ANALYTICS_QUERY_TIMEOUT_MS` (default 5000, valid range 1–60000). Invalid configuration fails closed before database access; a PostgreSQL timeout is returned as a sanitized 503.

The WSGI analytics server and FastAPI surface both expose `POST /v1/predict/demand/gold`. The FastAPI route forwards to the same bounded WSGI handler and records a tenant-scoped outcome audit. It accepts a bearer token and product key. It reads
14 consecutive daily labels from the current Gold demand mart, computes the
next-day feature vector on the server and returns the promoted model's version
with the prediction. Keep this route and the database private; the public
Pages uses a separate API+D1 synthetic fixture, not this Gold-backed model. See
[`docs/validation/data-08-demand-model.md`](docs/validation/data-08-demand-model.md)
for the exact contract and test boundary.

```sh
DATAFORGE_DATABASE_URL='postgresql://user:password@127.0.0.1:5432/warehouse' \
DATAFORGE_ANALYTICS_TOKEN='local-demo-secret' \
python analytics_server.py
```

Open `http://127.0.0.1:6790/`, enter the token, or request `/v1/analytics/revenue`, `/v1/analytics/quality` and `/v1/analytics/forecast` with `Authorization: Bearer ...`. The forecast endpoint exposes only validated metrics from a promoted local model manifest. The actual-versus-forecast holdout chart is available only when that manifest was trained from the repository's deterministic synthetic fixture; other sources return metrics without chart rows. An absent or invalid promoted manifest returns 503. Empty/missing tokens fail closed. This is a local demo endpoint, not a complete tenant/RBAC system or production edge deployment.
The WSGI API preserves a valid `X-Request-ID` (1–128 ASCII letters, digits, `.`, `_`, `:`, `-`) or generates a UUID for missing/invalid input, then returns it on every response. This supports local request correlation; it does not create distributed trace propagation by itself.
`/health` remains a process liveness response, and `/healthz` is its v2-compatible alias. `GET /readyz` returns 200 only when the analytics token, database URL, and valid query-timeout configuration are present and PostgreSQL contains both `gold_daily_revenue` and `data_pipeline_runs` with the columns used by their routes; it checks table shape with `LIMIT 0` queries and returns a generic 503 on missing configuration, schema, or database access. `GET /readyz/model` separately checks that the configured forecast manifest matches an MLflow model name/version/run, and that its registered artifact can load as a predictor. Both the WSGI service and FastAPI app expose this path. It returns only `ready`/`not_ready`; the loaded model is cached in-process by registry identity, and a new version or run loads a new model. This is a single-process readiness check, not multi-host cache coordination.

`GET /v1/analytics/freshness?dataset=gold_daily_revenue` exposes the authorized
Gold watermark, lag in seconds, stale flag, watermark status (`available`,
`future`, `invalid`, or `unknown`), and CDC lag summary. Future or invalid
watermarks fail closed as stale instead of appearing fresh. It accepts the
same USD/EUR selector as revenue; this route currently has the same single
local bearer-token boundary, not per-tenant RBAC. Both analytics routes reject
unknown query parameters and query strings over 2 KiB before database access.

`GET /v1/analytics/revenue` reads the allowlisted `gold_daily_revenue` dataset
with optional v2 `from`/`to` date bounds (or the existing `start`/`end`
aliases) and a parameterized keyset page (`limit=1..100`). Supplying both
aliases for the same bound is rejected as ambiguous. `group_by` and caller
`scope` are not implemented; both are rejected as unknown parameters until
the API has an approved dimension/authentication contract. Follow its opaque,
HMAC-signed `next_cursor` to retrieve the next page; cursors are bound to the
dataset, date range, and currency and fail closed if reused with different
filters. Responses include the v2 `as_of` timestamp and `currency` alongside
the existing `freshness` object. The cursor also carries a snapshot marker (row count and latest
Gold `updated_at` in the selected scope). Each request uses a read-only
repeatable-read transaction and rejects a changed marker with 409; the
dashboard asks the user to refresh and restart pagination. Unknown dataset IDs
return 404. The dashboard follows pages up to a bounded 100,000-row read and
asks the user to narrow the date range beyond that. Dataset authorization
remains the single local bearer token described above, not per-tenant RBAC.

## Authenticated batch pipeline API

The Mage batch loader uses `fixtures/booking_events.csv` by default. Set
`DATAFORGE_BATCH_INPUT_PATH` to a local CSV path, or pass `input_path` to the
loader, to ingest another file with the same six-column event contract.
An explicit `input_path` takes precedence. The loader preserves digit-only
IDs as strings and applies the same quality validation before writing to the
idempotent ledger. This is an operator-controlled local file input, not a
public upload endpoint.

Run `DATAFORGE_DATABASE_URL=... .venv/bin/python scripts/migrate_pipeline_run_pipelines.py` once before enabling either endpoint; it provisions/upgrades the durable ledger. API requests never create or alter tables. `POST /v1/pipeline-runs` accepts only `{"pipeline_name":"transport_revenue"}` and requires the analytics bearer plus an `Idempotency-Key` of 1–200 visible ASCII characters; keys are preserved exactly, and whitespace/control/Unicode values are rejected. The API records the run in PostgreSQL before invoking the pinned Mage executable configured by `DATAFORGE_MAGE_BIN` (default `mage`), and stores terminal status/exit code plus a bounded failure category (`timeout`, executable error, or nonzero process exit). It does not persist subprocess output. Replaying a key returns the same durable run; a recent in-progress run returns 202, and an abandoned run may be retried after `DATAFORGE_PIPELINE_LEASE_SECONDS` (default 900). Configure a bounded timeout with `DATAFORGE_PIPELINE_TIMEOUT_SECONDS` (default 600). `scripts/e2e_batch_pipeline_api.py` verifies unauthorized rejection, same-key replay and a fresh-key batch rerun without duplicate event ledger rows.

`POST /v1/replays` requires the same bearer and idempotency key and accepts `{"pipeline_name":"cdc_revenue_mart","replay_window":{"start_date":"YYYY-MM-DD","end_date":"YYYY-MM-DD"}}` for windows up to 366 days. The loader independently enforces canonical dates and the same bound before connecting to the warehouse. It rebuilds affected booking states from canonical CDC events, including the latest tombstone, and recomputes only affected date/currency Gold rows. The same key returns the same durable run; a fresh key reruns the window. `scripts/e2e_cdc_replay_api.py` verifies auth, two actual runs over the same window, idempotent replay, and stable booking-fact snapshot.

CDC source contracts are documented in `schemas/booking-event-v1.schema.json` and `schemas/booking-event-v2.schema.json`. Both schemas cap `amount_cents` at PostgreSQL's signed `bigint` maximum and reject whitespace-only event/booking IDs, matching the sink validator; batch and Kafka CDC validation quarantine out-of-range values before database insertion. The CDC mart transformer requires a non-empty string `booking_id` and checks amount and per-booking event counts before casting; the exporter validates Gold daily aggregate totals before upsert. Batch CSV loading preserves digit-only event and booking IDs as strings, and malformed non-string IDs are rejected. The sink remains backward-compatible with legacy unversioned v1 rows missing `currency_code` (normalized to USD); v2 USD/EUR rows require an explicit `schema_version: 2`. Unsupported versions, missing v2 version tags or mismatched fields are quarantined.

With the API running, verify authorization, invalid date ranges, exact API-to-Gold SQL agreement, quality counts against persisted reject tables, and dashboard sections with `DATAFORGE_ANALYTICS_TOKEN=... DATAFORGE_ANALYTICS_URL=http://127.0.0.1:6790 DATAFORGE_DATABASE_URL=... python scripts/e2e_analytics_api.py`.

## Forecast training and inference

`fixtures/forecast_daily_revenue.csv` is deterministic synthetic daily history. The trainer uses a chronological 80/20 split and past-only `daily-revenue-lag-v1` features, compares a linear candidate with a seasonal-naive lag-7 baseline, and refuses registration unless candidate WAPE is lower. It logs dataset SHA-256, feature version, params, MAE/RMSE/WAPE, model artifact and run to MLflow as a pending candidate. Training no longer advances the `champion` alias.

```sh
python -m pip install -r requirements.txt
python3.12 -m venv .venv-forecast
.venv-forecast/bin/pip install -r requirements-ml.txt
DATAFORGE_ML_PYTHON="$PWD/.venv-forecast/bin/python" mage run . forecast_training --test
DATAFORGE_ANALYTICS_TOKEN='local-demo-secret' .venv-forecast/bin/python analytics_server.py
```

`DATAFORGE_ML_PYTHON` points the Mage exporter to the separate ML environment, keeping MLflow's web dependencies out of Mage's pinned runtime. `POST /v1/predict` requires a bearer token and exactly `date` plus `history` in JSON: the day after training history and 14 finite non-negative daily revenue values. The serving feature vector is checked against training's lag formula using synthetic contract tests. Serving rejects unknown feature versions or a manifest column list that differs from the supported contract; legacy manifests with no feature version remain accepted when their columns match. The current model contract has no currency selector, so extra fields such as `currency_code` are rejected. It returns prediction, MLflow model version, feature version and run ID. Invalid input returns 422; missing model returns 503. Tracking DB, run artifacts and generated manifests are local runtime state under ignored paths; rerun training after a clean checkout.

Successful forecast requests append their validated 14-value history and model version to the local monitoring ledger. Authenticated `GET /v1/models/drift` compares the observed history distribution with the training-period fixture using PSI. It reports `unknown` until five distinct target dates, using the latest observation for a repeated date; corrupt windows or a non-positive/non-finite threshold also report `unknown`. Otherwise it reports `stable`/`drift` against `DATAFORGE_DRIFT_PSI_THRESHOLD` (default 0.25). The response states that labels are unavailable; this is covariate monitoring only, not model performance monitoring.

`POST /v1/models/DataForgeDailyRevenue/rollback` accepts `{"target_version":6,"expected_current_version":7}` and verifies the requested registry version, model load, and current `champion` alias revision before switching the alias and atomically replacing the serving manifest. The expected version must match both the serving manifest and alias, so stale rollback requests fail closed. Configure a separate `DATAFORGE_MODEL_ADMIN_TOKEN` for this privileged operation. Rollback now denies access if it is unset or equal to the analytics bearer. Prediction, drift monitoring and rollback resolve the manifest under `DATAFORGE_ARTIFACTS_DIR` when set, allowing each local deployment to use its own model state. `scripts/e2e_forecast_rollback.py` now trains two candidates from the synthetic fixture in temporary MLflow/artifact/monitoring storage, breaks only the temporary manifest, rejects unauthenticated rollback, restores the previous version and confirms prediction resumes. Successful transitions append an audit record under the configured artifact directory. If compensation cannot restore and verify the previous alias, the API returns 503 with `status=unknown` and bounded failure categories instead of implying rollback completed. This local E2E does not prove multi-host locking or deployed rollback.

### Forecast feature-contract decision

The separate [daily demand candidate contract](docs/validation/data-08-demand-model.md)
documents its one-day holdout, MLflow approval gate and remaining serving
work.

The daily revenue trainer intentionally does **not** consume the per-booking `booking-history-v1` contract yet; `--use-booking-history` fails closed until its daily label/cutoff contract is approved. Canonical daily revenue input also fails closed when it contains multiple currencies because the forecast API has no currency selector or FX conversion contract. The forecast target remains `revenue_cents` per `event_date`, with past daily lags; `booking-history-v1` is one row per booking at an `as_of` cutoff and contains paid/cancelled counts, amount/currency and event-age features. Joining those grains now would require an unapproved daily aggregation and could change revenue/cancellation semantics or leak events after a forecast origin. See [`docs/forecast-feature-contract-decision.md`](docs/forecast-feature-contract-decision.md) for the cutoff, holdout and acceptance requirements before integration. DATA-08 remains PARTIAL: the portfolio mart defines dense synthetic daily ordered-unit demand, and an isolated local candidate now beats the seasonal-naive baseline on a rolling one-day holdout. An authenticated `/v1/predict/demand` route and isolated promotion E2E now cover the synthetic contract; real product-line source, real-label reconciliation, real-data approval and deployed serving evidence remain open. DATA-16 remains PARTIAL; no forecast feature parity or production quality claim is implied.

## Drift-gated forecast retraining

`pipelines/forecast_retraining/triggers.yaml` defines an active Mage schedule (Monday 03:00 UTC). The pipeline checks authenticated `/v1/models/drift` and registers a candidate only when drift is reported, `labels_available` is exactly `true`, and at least 30 label rows are present. It skips when the warehouse cannot prove at least 30 contiguous USD Gold dates after the model's `train_end`. The exporter requires exactly one new candidate manifest with `promotion_status=pending_approval` and fails closed if the trainer reports a promoted model. Neither scheduled retraining nor the existing manual `forecast_training` pipeline promotes a model. Candidate metrics must beat seasonal-naive WAPE; explicit approval is then required:

```sh
python scripts/promote_forecast_candidate.py artifacts/candidates/<run_id>.json --expected-current-alias none
python scripts/promote_forecast_candidate.py artifacts/candidates/<run_id>.json --expected-current-alias 8 --approved-by reviewer@example.test
```

The promotion command rechecks the metric gate, updates the MLflow `champion` alias, writes the serving manifest and appends a promotion audit record. The local CLI's `--approved-by` remains an operator assertion. A privileged HTTP path is also available: `POST /v1/models/DataForgeDailyRevenue/promote` requires `DATAFORGE_MODEL_ADMIN_TOKEN` and a server-configured `DATAFORGE_MODEL_ADMIN_IDENTITY`; its body binds `run_id`, `expected_current_alias` and the candidate manifest's `sha256:` acceptance reference. The candidate-only Mage exporter returns that digest with its pending candidate output. The API resolves a pending candidate only inside the configured artifacts directory and returns 409 for digest or alias revision conflicts. This is a local admin approval boundary, not an identity provider or multi-person approval service. Configure optional failure delivery with `DATAFORGE_RETRAINING_ALERT_WEBHOOK` and, when required, `DATAFORGE_RETRAINING_ALERT_TOKEN`. Alerts include only pipeline name, error class and timestamp; delivery is best effort and the original pipeline failure is preserved. Unit tests verify authenticated/redacted alert requests and delivery failure handling through a mocked HTTP transport; Mage subprocess stderr is excluded from failure messages. Verify candidate-only behavior with `python scripts/e2e_forecast_retraining.py`; `scripts/e2e_mage_retraining_pipeline.py` runs manual training and an injected synthetic-drift Mage pipeline, expecting the manual candidate to remain pending while scheduled retraining skips without labels. Scheduled label loading now reads the warehouse Gold USD series in a read-only repeatable-read transaction, rejects date gaps, and passes the input frame to the trainer through a deleted-after-use CSV. The drift API declares labels available only when Gold has at least 30 contiguous dates after `train_end`. This warehouse path has in-process mock coverage but no live warehouse evidence. The Mage E2E refuses to run without `DATAFORGE_E2E_SYNTHETIC_DATABASE_URL` distinct from configured source/warehouse URLs; its HTTP server/E2E was not run in this session. On macOS, install a repo-local Jupyter kernel from the Mage environment with `.venv/bin/python scripts/install_mage_kernel.py`, then start Mage with `JUPYTER_PATH="$PWD/.jupyter" MAGE_DATA_DIR="$HOME/.mage_data" .venv/bin/mage start "$PWD" --host 127.0.0.1 --port 6789 --instance-type server_and_scheduler`. The repo-local kernel avoids selecting a different system Python. A successful weekly timed scheduler run is still an open acceptance gate. The manual pipeline still trains on synthetic history and does not establish production model quality.

Promotion also requires compare-and-set on the observed MLflow champion alias:
pass `none` when no alias exists or the current version with
`--expected-current-alias`. A stale version returns
`alias_revision_conflict` without changing the alias or serving manifest.

## Runtime UI

```sh
mage start . --host 127.0.0.1 --port 6789
```

### CDC source/sink quality gate

With the CDC source and warehouse URLs configured, run `DATAFORGE_DATABASE_URL=... DATAFORGE_SOURCE_DATABASE_URL=... python scripts/e2e_cdc_quality_gate.py`. `DATAFORGE_MIN_QUARANTINES` defaults to `1` and must be a positive integer. The gate checks every source event against its active canonical sink version (booking ID, event type, currency, amount and event time), source/sink counts per currency, canonical event-ID uniqueness, raw/quarantine Kafka coordinate uniqueness and that invalid events reached quarantine. Each database is read in a read-only repeatable-read transaction, keeping that database's own counts and row comparisons on one snapshot. The source and warehouse snapshots are independent, so run the gate after source writes are quiescent and CDC has caught up; the two databases do not provide one atomic cross-database snapshot. The decision logic has synthetic in-process coverage; the live gate still requires access to the source and warehouse databases. The CDC gate permits independently injected valid Kafka-only events, which are used by the malformed/mixed-currency quality E2E; batch fixture facts are verified separately by `scripts/e2e_mart_reconciliation.py` and dbt.

### dbt mart contracts

Install `requirements-dbt.txt` in an isolated virtual environment. Configure `DATAFORGE_DB_USER`, `DATAFORGE_DB_PASSWORD` and optional `DATAFORGE_DB_HOST`, `DATAFORGE_DB_PORT`, `DATAFORGE_DB_NAME`, `DATAFORGE_DB_SCHEMA`; secrets are resolved by dbt from the environment. Run `DBT_PROFILES_DIR="$PWD/dbt" dbt debug --project-dir dbt` and `DBT_PROFILES_DIR="$PWD/dbt" dbt build --project-dir dbt`. The project tests fact/date grain and valid booking states, then compares each daily Gold row against the booking-grain facts.

### PostgreSQL backup/restore check

With the local Compose PostgreSQL container running, execute `python3 scripts/e2e_postgres_restore.py`. It creates a PostgreSQL custom-format backup of `dataforge_warehouse`, restores it into a uniquely named disposable database, compares exact row counts for every user table, and drops only the disposable database. Override `DATAFORGE_POSTGRES_CONTAINER` or `DATAFORGE_RESTORE_SOURCE_DB` if the local Compose names differ. This verifies database restore only; it does not restore Kafka, object/model artifacts, or the complete application stack.

Run `.venv/bin/python scripts/e2e_artifact_restore.py` to snapshot and restore files under `artifacts/` and `mlruns/` into a disposable temporary directory, checksum every restored file, and use SQLite's online backup API for model tracking and monitoring databases. The source paths are read-only during the drill. The verifier compares SQLite schema/row dump hashes as well as table counts, detects source file/database content or inventory changes during the drill, rejects symlinks under snapshot roots, and fails when there is nothing to restore. `tests/test_artifact_restore_contract.py` exercises these checks with synthetic temporary roots; it does not read the existing artifact store.

Run `.venv/bin/python scripts/e2e_kafka_topic_restore.py` with local Kafka running to consume the configured application topic (default `dataforge.public.booking_events`), replay keys/values/headers in partition order to a uniquely named temporary topic, compare record digests, snapshot the configured sink consumer group's committed offsets (default `dataforge-canonical-sink-v1`), restore those offsets into a uniquely named temporary group, compare them, then delete only the temporary topic/group. This verifies application records and sink-group offsets, not KRaft metadata, Connect internal topics or broker-volume restoration. Full-stack RTO/RPO remains open.

Latest isolated restore checks passed: the source and warehouse PostgreSQL databases restored with row counts matching across 6 and 11 tables; Kafka replayed 1,441 records with matching digest and offset 1,441; and the artifact rehearsal matched 324 files plus two SQLite databases (72 table counts total) without changing source files. KRaft/Connect metadata, service cutover, full-stack recovery and measured RTO/RPO remain unverified; no recovery targets are approved.

The separate G03 synthetic broker rehearsal also passed KRaft quorum, topic metadata/config, 10 synthetic records and group-offset restoration using a new isolated volume. It did not read or mount the active source broker. The sanitized run evidence and resource/cleanup observations are in [`docs/validation/g03-synthetic-broker-restore-2026-12-21.json`](docs/validation/g03-synthetic-broker-restore-2026-12-21.json); this does not close full-stack recovery or production RTO/RPO.
# Fraud-risk baseline and lineage

`GET /v1/lineage?dataset_id=...` uses `DATAFORGE_LINEAGE_TOKEN` when configured,
separate from the analytics bearer; for local compatibility it falls back to
`DATAFORGE_ANALYTICS_TOKEN` when no governance token is set. The endpoint returns
dataset owner, classification, retention, grain, dependency and visible column
lineage. `column_classification` maps only visible columns; sensitive columns
remain absent from `columns`, that mapping and lineage dependencies.

`POST /v1/risk/score` uses the versioned booking feature contract when a registered model manifest is present and otherwise returns the explainable `rules-v1` baseline. Model-backed scoring reads accepted CDC event versions visible at the candidate `event_time`; feature history is selected from `canonical_booking_event_versions`, not the mutable canonical row. It fails closed when canonical booking history contains multiple currencies, because `paid_amount_cents` cannot be summed across currencies without conversion. The API requires the analytics bearer token; high scores recommend manual review and never automatically block a booking. Synthetic fraud labels support only a synthetic candidate, not real fraud efficacy. `GET /v1/features/booking?booking_id=...` and the offline `booking-history-v1` materializer share the accepted-version selector and aggregator. The CDC worker creates the version table and backfills current canonical rows at their `updated_at`; changes before this cutover cannot be reconstructed. Synthetic tests cover correction/delete after a fixed cutoff, and the recorded live PostgreSQL E2E verifies authenticated 401/200/404 behavior plus online/offline parity at two cutoffs; it does not reconstruct pre-cutover history or prove serving scale. Both feature paths reject missing, non-datetime or timezone-naive cutoffs. `GET /v1/lineage?dataset_id=...` reads dbt model dependencies, generated column lists, owner, retention and declared grain from `dbt/target/manifest.json` when present; otherwise it uses the versioned declared Bronze/Silver/Gold/serving graph and reports `manifest_status` as `missing`, `invalid`, or `dataset_not_in_manifest`; a loaded unique model is reported as `loaded`. Duplicate `dataset_id` query parameters, unknown parameters, malformed queries and query strings over 2 KiB return 400. Sensitive column names or columns marked restricted/confidential/PII/sensitive are omitted. The graph includes dbt model/source dependencies and static output-to-input column lineage parsed from compiled SQL with pinned `sqlglot`; ambiguous joins or duplicate resource names are omitted instead of attributed arbitrarily, and wildcard projections are flagged with `column_lineage_has_wildcard_projection`. Uncompiled Jinja models report column lineage as unavailable. Selected analytics queries also record parsed column-access observations after successful execution in a bounded SQLite monitoring ledger, with an in-memory fallback if persistence fails. Observations are exposed as `runtime_column_access_observations`, not inferred as complete output lineage. In-process tests simulate a process restart against a temporary SQLite file and verify the authenticated WSGI route reads persisted observations; live database/HTTP capture and multi-host durability remain unproven. Sensitive output and input columns are omitted. Missing owner/retention/grain metadata is reported as `unassigned`/`unspecified`. Refresh compiled lineage in an isolated environment so dbt dependencies do not replace Mage pins: `python3.12 -m venv .venv-dbt`, `.venv-dbt/bin/pip install -r requirements-dbt.txt`, then set `DATAFORGE_DB_USER`, `DATAFORGE_DB_PASSWORD`, `DATAFORGE_DB_HOST`, `DATAFORGE_DB_PORT` and `DATAFORGE_DB_NAME` and run `.venv-dbt/bin/dbt compile --project-dir dbt --profiles-dir dbt --no-introspect`. `scripts/e2e_fraud_risk_api.py` checks authorization, feature validation, risk bands and declared lineage. `scripts/e2e_feature_store_live.py` checks 401/200/404 and creates a temporary live PostgreSQL fixture with paid, cancelled, tombstoned and future events. It compares two point-in-time API snapshots against independent offline expected feature values, then deletes the fixture. `DATAFORGE_DATABASE_URL=... python scripts/materialize_booking_feature_dataset.py --as-of 2026-12-24T00:00:00+00:00 --output /tmp/booking-features.csv` exports one row per booking from the warehouse using the same `booking-history-v1` aggregation as serving. The synthetic fraud trainer now creates point-in-time snapshots through that same contract; forecast model training remains on its separate Gold feature path.


### Synthetic fraud model (DATA-15)
`fixtures/fraud_events_synthetic.csv` is a deterministic, intentionally imbalanced synthetic dataset. Each label row is represented as a synthetic booking with two paid events and one cancellation, and the feature builder aggregates only rows visible at that sample's decision cutoff. Run `DATAFORGE_DATABASE_URL=postgresql://... .venv/bin/python scripts/e2e_fraud_model.py` against the migrated warehouse to compare baseline and class-balanced logistic regression on a chronological 80/20 split, choose the candidate decision threshold using training data only, register the model in a temporary MLflow registry and exercise authenticated `/v1/risk/score` serving with canonical history. A history-trained model fails closed if the database is unavailable. The E2E independently rescores the returned serving snapshot and checks probability parity, including tombstone exclusion. For a persistent local candidate, run `.venv/bin/python train_fraud_model.py`; this writes `artifacts/fraud_model.json` and registers `DataForgeFraudRisk`. Results measure only this synthetic label generator and must not be presented as real fraud efficacy. The score may recommend manual review; it never automatically blocks a payment.
