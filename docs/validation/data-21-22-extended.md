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
