# DATA-21/22 extended acceptance status

This reconciles later local evidence with the older exploratory note. Runtime
results are historical local synthetic evidence and were not rerun in the
current restricted session. See [DATA-21](data-21-gold.md) and
[DATA-22](data-22-fastapi.md) for command details and limits.

## Verified in the recorded local workload

- Gold publication checks compare canonical facts and aggregates in both
  directions, enforce booking membership and currency/date grain, and retain
  publication manifests. Concurrent writer checks used four independent
  workers on a tiny private fixture; they prove lock behavior, not capacity.
- The analytics API/dashboard has recorded SQL parity for USD/EUR, date filters,
  pagination and quality/freshness fields. Synthetic authorization checks
  cover unauthenticated access, invalid filters and tenant mismatch. The
  authenticated browser/API evidence is documented in `data-22-fastapi.md`.
- Runtime column lineage is persisted with sensitive-column suppression and
  bounded retention; dbt manifest lineage includes ownership, classification,
  retention and grain metadata. Static and runtime lineage tests are local
  contract evidence, not proof that every SQL dialect/query is fully traced.
- A recorded local freshness exercise observed backlog 0→1→0, with five
  sequential 20-event bursts reconciling 20/20 facts each. This is one
  single-partition local stack.

## Still open

- No approved source-to-Gold freshness SLA or alert threshold has been
  established. The oldest historical Gold row's age is not pipeline lag.
- Five small bursts and four writers do not establish representative
  throughput, CPU/RAM, large-table query latency, sustained load or cost.
- The exact weekly Mage 03:00 UTC firing has not been observed at its declared
  schedule time. It must remain unproven until a genuine scheduled run occurs.
- Runtime lineage is partial for unsupported SQL, complete output-to-input
  expression coverage, multi-host persistence and access-review evidence.
- V2 DATA-21/22 acceptance remains separate from this baseline evidence and
  must not be marked PASS without its own mapped acceptance run.

## Fresh local CDC-to-Gold timing recheck

The disposable local Python 3.12 environment installed `requirements.txt` and
passed `pip check`. With the existing loopback PostgreSQL 16, Kafka and
Debezium containers healthy, `MAGE_DISABLE_TRACKING=1 .venv/bin/python -m
scripts.e2e_cdc_event_to_gold_latency` completed five sequential bursts of 20
synthetic source events. Each burst had 20 canonical rows and 20 matching Gold
facts. The measured commit-to-Gold-ready latencies were 3500.840, 3581.848,
3436.212, 3455.520 and 3464.044 ms: round p50 3464.044 ms and p95/p99
3581.848 ms. The harness deleted its source rows and replayed the deletes into
the mart. This was a warm, single-partition, single-host run with a full Gold
rebuild per burst; it does not measure concurrent production load, CPU/RAM,
cost, a matched upstream baseline, or an approved freshness SLA.

The first attempt exposed a harness bug: it defaulted to the warehouse URL
for its own SQL checks but did not pass that URL to Mage. A second attempt
exposed a missing project import path for `gold_publication`. The harness now
passes both values to the Mage subprocess; the final run returned `PASS`.
