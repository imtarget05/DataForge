# Candidate walkthrough — DataForge

This sheet prepares the portfolio owner to demonstrate and debug the source;
it does not sign off G12.

## Demonstrate

1. Use the [synthetic public reconciliation slice](https://dataforge-lab-tan.pages.dev/)
   to add a late event, reconcile, repeat the operation and reload. Explain
   that its Pages/D1 state is separate from private Mage/Kafka/PostgreSQL.
2. Trace a Debezium event through `scripts/spark_cdc.py`,
   `scripts/cdc_consumer.py` and Gold publication. Point to source coordinates,
   schema quarantine, replay deduplication and the data quality contract.
3. Run `EDGE_DEMO_URL=https://dataforge-lab-tan.pages.dev node scripts/edge_demo_smoke.mjs`
   and `.venv/bin/python -m unittest tests.test_quality_and_aggregation
   tests.test_cdc_replay_api_contract -q`. With the isolated local stack,
   run `.venv/bin/python -m scripts.e2e_isolated_debezium` using the Spark
   connector jars and a temporary warehouse schema.

## Debug aloud

- A source event changes schema unexpectedly. Show where the raw coordinate
  survives, why canonical/Gold are unchanged, and how the alert is deduplicated.
- A connector task restarts after WAL capture. Explain offset continuity and
  why a `RUNNING` status alone is weaker than processing the next event.
- A model candidate beats a baseline but lacks approval. Explain why serving
  must not change; then describe the Kubernetes rollback evidence and limits.

Record your own command output and debugging decisions. The core Mage
dependency audit remains red; explain the exact finding rather than hiding
the gate. See [CDC evidence](validation/data-20-debezium.md) and
[audit evidence](security/pip-audit-2026-12-21.md). G12 remains open until
the owner completes the walkthrough.
