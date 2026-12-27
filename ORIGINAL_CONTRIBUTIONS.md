# Original Contributions

The [pinned Mage template comparison](docs/provenance/mage-0.9.81-file-matches.json) identifies five nonempty files copied byte-for-byte from Mage's generated project template at tag `0.9.81`, including the Titanic example loader/exporter, missing-values transformer, example pipeline metadata and `io_config.yaml`. Those files are upstream template material, not original DataForge features. Twelve empty package initializers also match the upstream empty blob. The comparison does not prove authorship of the remaining files or of modified template content.

## Transport booking event ledger and revenue mart

- `data_loaders/load_booking_events.py`: reads version-shaped synthetic events from `fixtures/booking_events.csv`.
- `transformers/deduplicate_and_aggregate.py`: deduplicates by event ID, counts paid/cancelled bookings and aggregates daily revenue.
- `data_exporters/export_revenue_mart.py`: writes `artifacts/gold_daily_revenue.csv` and optionally upserts a PostgreSQL Gold mart.
- With `DATAFORGE_DATABASE_URL`, the loader records fixture events in `booking_event_cdc` using the event ID as an idempotency key; the block returns the canonical ledger snapshot for deterministic rebuilds.
- Mage block tests reconcile output to the actual input rather than a fixed fixture total. Live run passed 2/2 block tests; incremental insert and replay preserved unique event counts 5→6→6.
- Quality gate rejects missing identifiers, unsupported event types, invalid/negative/non-integral cents and missing timestamps; PostgreSQL mode stores rejected payload plus stable reason/fingerprint in `booking_event_rejects`. Aggregation first deduplicates source event ID, then selects each booking's latest event state, excluding cancelled bookings from paid revenue.

Upstream Mage provides pipeline orchestration, decorators, UI and execution runtime; those are not claimed as original work. The Postgres event ledger is not WAL CDC and is not Kafka streaming.

## Read-only Gold analytics

- `analytics_server.py` exposes a loopback WSGI dashboard and `GET /v1/analytics/revenue` over the PostgreSQL mart, with parameterized date filters and a freshness status.
- The API requires an explicit bearer token and fails closed when unset or invalid. Manual live checks returned 401 without a token and returned three SQL-backed daily rows with a non-stale marker using the local synthetic mart.
- This is a local demo read path; tenant/RBAC, Nginx, TLS, rate limits and deployment/restore acceptance remain open.

## Reproducible forecasting and versioned inference

- `fixtures/forecast_daily_revenue.csv` is explicitly synthetic and deterministic. `train_forecast.py` uses chronological holdout, past-only lag features, a seasonal-naive baseline, and rejects candidates that do not beat it on WAPE.
- MLflow stores the dataset digest, model parameters, MAE/RMSE/WAPE, model artifact, run, registry version and `champion` alias in local SQLite/filesystem state.
- `analytics_server.py` serves authenticated `POST /v1/predict`, validates payload and returns model version/run trace. Two runs reproduced metrics; restart inference returned the promoted model version.
- Evidence only covers this synthetic series and local filesystem tracking. No claims about real demand accuracy, remote store durability, drift, rollback or production RBAC.

## Logical PostgreSQL CDC and replay-safe Kafka sink

- `infra/docker-compose.yml` supplies isolated Postgres logical source, Apache Kafka and Debezium Connect; `infra/register_cdc_connector.py` configures the Debezium PostgreSQL source.
- `scripts/cdc_consumer.py` uses manual Kafka commits after transactional raw-offset persistence and canonical upsert/delete; `scripts/e2e_cdc_wal.py` verifies insert/update/delete and sink-commit/Kafka-offset crash replay. Mage pipeline `cdc_streaming` invokes the bounded worker.
- CDC consumer validates operation, entity identity, event type, integer non-negative cents and event time. Invalid messages are persisted to `cdc_quarantine_events` in the raw sink transaction, then the offset is committed; E2E injects an invalid booking and verifies no canonical row appears.
- This locally verified single-node demo has no cluster replication, TLS/SASL, public exposure or production durability claim. The CSV fixture ledger remains a separate batch path.
