# DATA-19/20 extended acceptance status

This supplements the bounded local evidence in [DATA-19](data-19-spark.md) and
[DATA-20](data-20-debezium.md). All runtime results below are historical local
synthetic evidence; the current session did not rerun Spark, Kafka, Debezium,
or PostgreSQL.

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
- Historical local runs are not current-session verification and are not
  production RTO/RPO or source-safety evidence. No source topic, group or stack
  was touched in the current restricted session.
