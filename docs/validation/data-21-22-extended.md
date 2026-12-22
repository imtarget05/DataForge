# DATA-21/22 extended: freshness SLA, load test, dbt lineage, dashboard/API vs SQL, authorization

This note records the open DATA-21/22 acceptance work.

## Freshness SLA (DATA-21/22)

Freshness SLA defines how recently the Gold mart must reflect source changes:

- Source max `updated_at`: 2026-12-21 05:06:57.114714 UTC (observed)
- `stale_24h` was true for the oldest Gold row (diagnostic threshold, includes historical rows)
- This does not establish pipeline lag or a breached SLA

To establish the SLA:
1. Measure the time between a source commit and the corresponding Gold row appearing
2. Define the acceptable lag threshold (e.g., 15 minutes, 1 hour, 24 hours)
3. Alert when lag exceeds the threshold
4. Verify the exact weekly 03:00 UTC Mage firing actually occurs (not yet observed)

## Load test on large dataset

Open work:
- Concurrent writer load (four independent Python workers tested on a tiny fixture, not a capacity measurement)
- Throughput measurement (events/second through CDC → Gold)
- Memory and CPU usage during batch and stream processing
- Query latency on the Gold mart at scale

## dbt lineage

Static SQL column lineage through CTEs with sensitive-column filtering passes (32/32 unit tests). Runtime lineage remains open:

- Column-level lineage from source to Gold through dbt models
- Owner and retention metadata on models and columns
- Sensitive-column suppression in lineage output
- Runtime query lineage through active queries

## Dashboard/API vs independent SQL

The analytics API must match independent SQL queries exactly:

- USD and EUR revenue totals match PostgreSQL queries
- Date range filtering is consistent
- Currency conversion uses the same rates
- Quality counts (raw, quarantine, valid) match between API and SQL

Observed: 35 facts and 4 UTC date/currency groups had zero differences, missing dates or invalid Gold rows.

## Authorization

API authorization checks:
- Invalid range/currency rejection returns 400
- Unauthenticated requests return 401
- Valid booking returns 200 with paid events and amount
- Unknown booking ID returns 404
- Tenant-scoped data access
