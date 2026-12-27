# DATA-19/20 extended acceptance status

This supplements the bounded local evidence in [DATA-19](data-19-spark.md) and
[DATA-20](data-20-debezium.md). DATA-19 was rerun on isolated local
Spark/Kafka/PostgreSQL fixtures on 27 Dec 2026; see its page for the current
result. DATA-20 also has a new isolated Debezium source/WAL/replay run; see
its page. The retained-topic result below remains historical.

## Verified on the recorded single-partition fixtures

- DATA-19 Spark batch and available-now stream consumed the same synthetic
  event set and reconciled the same Silver facts and Gold totals. The fixture
  includes an earlier-date correction, delete, duplicate business event and
  invalid JSON. A JVM interruption test verified durable raw positions and
  withheld the completion marker until replay completed. See `data-19-spark.md`.
- DATA-20 historical Debezium evidence covers source WAL insert/update/delete,
  positive LSNs, Kafka tombstone handling, schema v1/v2 normalization, replay
  from a second checkpoint and stable canonical state. See
  `data-20-debezium.md`.
- A fresh disposable DATA-20 source on 27 Dec verified snapshot, source-schema
  v1/v2 transition, positive WAL LSNs, tombstone, replay idempotence and
  repeatable Mage Gold without reading the pre-existing source topic. A second
  run quarantined an unexpected source column without changing Gold; a local
  one-shot monitor emitted a payload-free alert and retried after a simulated
  log-sink failure.
- The Spark run contract also has mock-only tests for earliest offsets,
  fail-on-data-loss, bounded available-now offsets, partition ordering and
  withholding the batch marker after a sink failure. These tests do not run
  Spark or prove checkpoint recovery.

## Still open

- DATA-19 now has one bounded four-partition USD/EUR run with one-day and
  seven-day corrections, delete and cross-partition ambiguity. It still lacks
  a broader late-event matrix, production-like throughput, concurrent workers
  and repeated independent multi-partition JVM restart evidence.
- DATA-20 does not cover every compatible/incompatible source-schema change.
  Removed-column, non-null default, incompatible type-change alert delivery to
  an external receiver and broader partition/recovery cases remain open. Fresh
  independent source provenance is now covered for the bounded fixture.
- The current DATA-19 runs are bounded synthetic evidence, not production
  RTO/RPO or production source-safety evidence.
