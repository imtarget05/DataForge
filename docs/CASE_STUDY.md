# DataForge: replay-safe CDC to currency-grain Gold

## Problem

Replaying or rebuilding a booking revenue mart must not count an event twice,
silently reorder an ambiguous cross-partition event, or combine currencies
into one total. Late corrections, deletes, tombstones, malformed records, and
partial sink/checkpoint failures must remain explainable.

## Architecture

```text
CSV batch fixture ───────────┐
                             ├─> quality contract ─> canonical booking state
PostgreSQL WAL / Debezium    │         │                    │
  -> Kafka topic/partition   └─> raw coordinate log         └─> booking facts
       -> Spark batch/stream         + quarantine                 │
                                                                 v
                                                     (UTC day, currency) Gold
                                                                 │
                                                  reconciliation / read-only BI
```

Batch ingestion and CDC are separate inputs with explicit contracts. CDC raw
coordinates are `(topic, partition, offset)`; canonical booking state is
derived only from validated events. Gold groups by UTC date and currency and
uses integer minor units. A cross-partition event-key move is quarantined
because offsets from different partitions do not define a safe global order.

## Decisions and trade-offs

- Keep the raw coordinate ledger, quarantine, and canonical state distinct;
  operators can investigate discarded inputs without publishing them as facts.
- A Kafka offset is committed only after the sink transaction succeeds.
  Replaying an already persisted coordinate is idempotent.
- `REPLICA IDENTITY FULL` preserves delete images; a keyed tombstone is kept
  as a raw compaction marker rather than treated as a booking row.
- Treat mixed currencies on one booking and ambiguous cross-partition order
  as explicit failures/quarantine, not implicit conversion or last-write-wins.
- Use a small local synthetic Kafka/PostgreSQL stack for reproducibility.
  This is a bounded correctness drill, not a distributed throughput claim.
- Mage remains the pipeline platform; this case does not replace it with a
  second scheduler or claim that a scheduled production run was observed.

## Evidence

The historical local four-partition drill in
[`validation/data-19-spark.md`](validation/data-19-spark.md) used 4,000
synthetic USD/EUR events followed by a late correction, delete,
cross-partition key movement, keyed tombstone, and malformed JSON. Both batch
and available-now stream processed 4,006 raw coordinates, quarantined the
malformed and ambiguous events, and produced the same 3,999 booking facts and
four currency/date Gold groups. Recorded fact and Gold fingerprints are
`92de35e9f3a0f836b5036401c009cabf` and
`3071a3267c1ce6f40f9d7ac762560659`.

The same evidence page records a separate single-partition injected JVM
interruption after sink persistence but before checkpoint completion. Restart
replay and a repeated Gold refresh matched the expected facts and aggregates.
These runtime checks are dated historical evidence from the local synthetic
environment; they were not re-run as part of this documentation checkpoint.

Current targeted test run in an isolated environment:

```text
pytest -q tests/test_cdc_quality_gate.py tests/test_spark_cdc_contract.py tests/test_spark_cdc_run_contract.py
20 passed, 6 subtests passed
```

The tests cover validation/rejection contracts and Spark launcher/batch
completion guards without requiring a live Kafka broker or PostgreSQL.

An additional attempt to collect the schema-version and CDC aggregation tests
(`pytest -q tests/test_quality_and_aggregation.py ...`) stopped during
collection because `mage_ai` is absent from the isolated environment. The
four-partition schema-drift and replay result above is historical local
evidence from 27 Dec 2026, not a run repeated at this checkpoint's HEAD.

## Limits

- No live Debezium/source-system parity, production data, production
  availability, or throughput/SLA claim.
- The multi-partition runtime run is four partitions and synthetic payloads;
  it does not establish scaling or a multi-partition JVM crash recovery.
- The independent booking-grain mart is not an order-line commerce mart.
- A full local Mage/Kafka/PostgreSQL end-to-end run was not repeated for this
  handoff; use the commands and setup recorded in the validation evidence.
- The project has an outstanding dependency-security review recorded in the
  README's validation notes; this case study does not imply a clean audit.

## Attribution and contribution

DataForge extends Mage AI. Follow the repository's existing upstream and
license notices; this checkpoint adds case-study documentation and records
existing source/test evidence. No new CDC pipeline implementation is claimed
as part of this checkpoint. The documentation was AI-assisted and requires
maintainer review before portfolio publication.
