# DATA-19/20 extended acceptance status

This supplements the bounded local evidence in [DATA-19](data-19-spark.md) and
[DATA-20](data-20-debezium.md). DATA-19 was rerun on an isolated local
Spark/Kafka/PostgreSQL fixture on 27 Dec 2026; see its page for the current
result. The DATA-20 Debezium result below remains historical.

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
- The Spark run contract also has mock-only tests for earliest offsets,
  fail-on-data-loss, bounded available-now offsets, partition ordering and
  withholding the batch marker after a sink failure. These tests do not run
  Spark or prove checkpoint recovery.

## Still open

- DATA-19 does not have the full one-day/seven-day/multiple-late-event matrix,
  multi-partition scale, production-like throughput, or repeated independent
  JVM restart evidence. Currency remains part of the aggregate grain; the
  historical fixture is not broad mixed-currency acceptance.
- DATA-20 does not cover every compatible/incompatible source-schema change.
  Removed-column, non-null default, incompatible type-change alerting, fresh
  independent source provenance and broader partition/recovery cases remain
  open.
- The current DATA-19 run is single-partition synthetic evidence, not
  production RTO/RPO or source-safety evidence. DATA-20 was not rerun here.
