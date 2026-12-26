# Forecast feature-contract decision

**Decision:** do not connect `booking-history-v1` to daily revenue training until a canonical, time-aligned history and explicit daily aggregation contract are available. This is a deliberate semantic boundary, not an implementation omission hidden behind a join.

## Current grains and meanings

- `train_forecast.py` predicts `revenue_cents` per `event_date` from the deterministic daily fixture. Its input features are a day index, weekday, seven-day and fourteen-day lags, and the difference between those lags. The chronological holdout and seasonal-naive comparison operate on the same daily target.
- `booking_feature_dataset.py` materializes one versioned row per booking from canonical events at `snapshot_as_of`. `booking-history-v1` includes paid/cancelled event counts, paid cents, currency indicators and event-time age/first/last timestamps. When one booking contains multiple currencies, the scalar `paid_amount_cents` and `currency_code` are null while counts and `multiple_currencies` remain available; no cross-currency total is reported without an FX contract. It is also used by the online booking feature endpoint and the synthetic fraud workflow.
- The available daily forecast fixture is not a canonical per-booking event history aligned to those point-in-time snapshots. A join or ad hoc group-by would invent the treatment of event dates, cancellations, mixed currencies and forecast cutoffs.
- The optional PostgreSQL daily loader reads the current `canonical_booking_events` sink, excludes tombstones, and filters by `event_time`. That sink overwrites older event state, so this query cannot reconstruct what was visible at a historical forecast origin before a later correction. It now checks the latest canonical `updated_at` and rejects a cutoff earlier than that mutation boundary, with the boundary check and row scan on one read-only repeatable-read snapshot. A cutoff at/after the boundary is only a current-state snapshot, not proof of strict historical point-in-time training; exact origin visibility still requires immutable history and an approved label contract.

## DATA-08 acceptance boundary

The portfolio spec calls DATA-08 **Demand Forecasting** and describes daily
order/product demand. The implemented candidate forecasts `revenue_cents`, so
its current metrics establish revenue forecasting only; they do not establish
the named demand target. A separate synthetic order-line mart contract now
defines booked demand as gross line quantity per UTC order date and product,
including cancelled lines. Contract v2 materializes zero-demand dates between
each product's first and last observed order dates. Those bounds do not
establish actual product launch or retirement dates. This contract is not
present in the booking CDC source. `train_demand_forecast.py` now trains a
separate one-product, rolling one-day candidate from a contiguous demand
series and registers it in MLflow only when it beats seasonal naive on a
chronological holdout. Promotion plumbing now has an isolated synthetic E2E,
and an authenticated local demand inference route now consumes a promoted
manifest. No real-data candidate has been approved or served.
The current source event contract in
`data_loaders/load_booking_events.py` contains `event_id`, `booking_id`,
`event_type`, `amount_cents`, `currency_code`, and `event_time`, with event
types `booking.paid.v1` and `booking.cancelled.v1`. It has no order creation
timestamp or separate order-submitted event. The CDC loader selects the latest
event state per booking and sets the fact date from that latest event time.
Consequently, Gold `paid_bookings` is a count of current paid booking states
grouped by their latest state event date, not a proven count of orders created
on that date. A later cancellation can move a booking to a different date and
remove it from the paid count. The synthetic revenue fixture cannot supply
missing demand labels.

DATA-08 remains **PARTIAL**. A local-only synthetic candidate now defines the
target as gross ordered units per product and UTC order day, uses a rolling
one-day evaluation with a seasonal-naive baseline, and registers to isolated
MLflow only when it beats that baseline. Its manifest records the target,
feature cutoff policy, holdout dates and pending-approval status. This is
candidate evidence only. The promotion plumbing has a synthetic-only E2E for
missing approval, report-digest mismatch, stale alias revision and a successful
temporary MLflow champion/manifest transition. The same product-line source is
not integrated with CDC/warehouse history, real labels are not reconciled, and
the authenticated route has only synthetic in-process evidence. No real-data
approval or deployed demand service exists. Do not relabel the revenue model
or present
`paid_bookings` as orders created. Existing revenue training, baseline,
candidate registration and serving evidence remain valid only for their
stated revenue target.

## Synthetic demand candidate verification, 26 Dec 2026

On the local Python 3.12.13 ML environment, `tests.test_demand_forecast`
passed **10/10** and `scripts.e2e_demand_candidate` passed using its deterministic
120-day, one-product synthetic fixture and a fresh temporary SQLite-backed
MLflow registry. The rolling one-day holdout spans 2026-04-09 through
2026-04-30 (22 targets); seasonal-naive WAPE was **3.00%** and candidate WAPE
was **0.45%**. The E2E verified the registry version against the run ID and
checked the manifest's target, horizon, feature cutoff and holdout bounds.
Promotion remained `pending_approval`; the temporary registry and artifacts
were removed when the test exited. This is reproducible local synthetic
evidence only. The fixture's smooth weekly pattern and trend do not establish
quality on real demand, an approved product-line source, serving behavior or
production promotion criteria.

## Synthetic demand promotion plumbing, 26 Dec 2026

`tests.test_demand_promotion_contract` passed **2/2** and
`scripts.e2e_demand_promotion` passed with a fresh temporary SQLite-backed
MLflow registry. The E2E rejected a missing approval and mismatched manifest
digest, returned a conflict for a stale champion revision, then recorded the
approved synthetic candidate as champion and wrote `demand_model.json` with an
audit status of `recorded`. A seeded revenue manifest remained byte-for-byte
unchanged, verifying the demand promotion path does not overwrite the separate
revenue model state. Its artifacts and registry were removed with the
temporary directory. The reviewer identity and fixture are synthetic test
inputs; this does not approve a real model or establish deployed serving.

## Booking feature store temporal history

`booking-history-v1` now has an immutable
`canonical_booking_event_versions` table. The CDC sink writes a version only
when the canonical upsert accepts the source position, and records `visible_at`
with the database clock. Online and offline feature readers select the latest
accepted version visible at `as_of`, then apply the event-time cutoff and shared
aggregation. A same-time version tie across different Kafka partitions fails
closed because partition offsets cannot establish order across partitions.
Synthetic unit cases prove a correction or delete visible after a cutoff does
not alter that earlier snapshot. The live database migration and E2E have not
been run in this session.

On first startup against an existing warehouse, the consumer idempotently
backfills each current canonical row as one version at its `updated_at` time.
That establishes a usable current-state baseline; it cannot reconstruct
corrections or deletes that happened before the version table existed. Strict
historical PIT acceptance still needs a live E2E after migration that creates
an accepted event version, changes/deletes it after a fixed cutoff, and compares
online and offline snapshots before and after that later change. The daily
revenue trainer remains separate until it has a canonical time-aligned source
and label contract.

Therefore the trainer, target, inference contract and current candidate/holdout results remain unchanged. The trainer now rejects multi-currency daily input rather than summing currencies, and its `--use-booking-history` option fails before any database or model-runtime access. Do not copy future booking totals into daily rows or use a feature snapshot created after the prediction origin.

## Requirements before integration

1. Define a forecast origin `t` and horizon. Every training/serving feature must be computable from canonical records visible no later than `t`; the forecast label must cover only the explicitly defined future interval after `t`.
2. Define a daily aggregation that preserves the approved revenue target and cancellation policy, and keeps currencies separated unless a documented FX conversion contract exists.
3. Build chronological examples from the same canonical source for all origins. At each origin, materialize point-in-time features first, then attach future labels. Keep the existing chronological holdout methodology and seasonal-naive baseline, comparing models on identical origins, labels and horizon.
4. Prove with fixtures that events after `t`, future corrections and tombstones cannot affect features at `t`; verify the offline materializer and online feature contract agree for identical booking cutoffs. Verify currency isolation and daily target reconciliation independently.
5. Only then compare the candidate against the baseline. Record the canonical dataset hash, feature version, target definition, cutoff policy and holdout dates. Reject the integration if the candidate does not improve the agreed metric without changing the target semantics.

Until these inputs and checks exist, keep `booking-history-v1` in its booking-grain endpoint and fraud path, and keep daily forecast training on its existing past-only daily features. DATA-16 remains PARTIAL.

## Local contract verification, 26 Dec 2026

The existing Python 3.12 ML environment ran
`/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_booking_feature_dataset tests.test_feature_contract -q`: **28/28
passed**. The synthetic in-process cases cover cutoff-bounded online/offline
queries, event-version visibility, late corrections and tombstones, ambiguous
cross-partition ordering, currency separation, and rejecting an unapproved
booking-history training path before database access. They mock database
access and do not prove that the immutable-version migration or live database
loader works after deployment. The combined forecast benchmark-contract and
daily-feature suite
`/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_forecast_benchmark_contract tests.test_daily_forecast_features -q`
passed **29/29** in the same environment. DATA-16 remains PARTIAL until the
canonical daily label and cancellation semantics are explicitly defined and
the live migration/E2E evidence exists.

Additional synthetic checks passed in the same local-only setup:
`PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages
/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_fraud_history_requirement -q` passed **7/7**, and
`PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages
MLFLOW_DISABLE_AGENT_HINT=1 /private/tmp/dataforge-mlflow3-review/bin/python
-m unittest tests.test_forecast_request_validation -q` passed **3/3**. These
exercise synthetic temporal fraud splits/history requirements and forecast
request validation. They do not establish real fraud efficacy, external
identity, or live database serving.
