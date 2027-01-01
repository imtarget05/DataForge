# DataForge interview guide

## One-minute summary

DataForge's data engineering case is a replay-safe booking CDC path that
keeps raw source coordinates, quarantine, canonical booking state, and
currency-grain Gold separate. It compares batch and available-now stream
outputs on deterministic synthetic inputs and tests a sink/checkpoint restart
boundary. Its evidence is local and bounded; it is not a production-scale
claim.

## Discussion prompts

### Why is `(topic, partition, offset)` the raw idempotency key?

It identifies one source record even when business identifiers are absent or
malformed. The sink persists the raw coordinate and canonical effect in one
transaction, then acknowledges the Kafka offset. A retry can recognize that
the durable effect already exists.

### Why quarantine a cross-partition event-key move?

Offsets only order records within one partition. Without an explicit source
version or global sequence, choosing the event with the numerically larger
offset invents an ordering. Quarantining makes the ambiguity visible and
prevents unsafe canonical state.

### Why group Gold by currency?

USD and EUR minor units are not additive. The mart keeps currency in the
grain and uses integer cents to avoid floating-point rounding in revenue
reconciliation.

### What does the recovery evidence prove?

The local synthetic drill kills the Spark process between durable sink work
and checkpoint completion, restarts from the same checkpoint, and checks
stable raw coordinates, facts, and Gold fingerprints. It tests a specific
failure boundary, not broker/warehouse high availability.

### What would be required before production?

Representative source contracts and volume, broker and database security,
multi-node fault tests, retention and replay procedures, alert routing,
compatibility-tested dependency remediation, and operational SLOs. The
current local demo does not establish these.

## Honest contribution statement

The CDC and Gold implementations predate this checkpoint. This handoff
contributes case-study and interview documentation plus a fresh targeted test
run; it does not claim authorship of the existing pipeline or historical
runtime evidence.
