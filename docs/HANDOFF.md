# DataForge handoff checkpoint

- Repository: <https://github.com/imtarget05/DataForge>
- Base SHA: `87ba81bb75c4bef11fb716666231ec0d16f8e28a`
- Work branch: `feature/batch-cdc-parity-evidence`
- Checkpoint commit: `1f8c5abe9e7b82d989a8f6e9e35400a06ebda45b` (local only)
- PR: not created
- Open issues/PRs: none found during the session audit
- Scope completed: case-study, interview, and handoff documentation; no
  application source was changed because the repository already contains
  the replay, quarantine, currency-grain Gold, and multi-partition evidence
  required by this case.

## Files changed in this checkpoint

- `README.md`
- `docs/CASE_STUDY.md`
- `docs/INTERVIEW.md`
- `docs/HANDOFF.md`

## Verification

Command run in the session's isolated Python environment:

```text
pytest -q tests/test_cdc_quality_gate.py tests/test_spark_cdc_contract.py tests/test_spark_cdc_run_contract.py
20 passed, 6 subtests passed
```

The attempted additional schema-version/aggregation collection
(`pytest -q tests/test_quality_and_aggregation.py ...`) was blocked because
`mage_ai` is missing in the isolated environment. The schema-drift
quarantine/replay evidence in DATA-20 is historical (27 Dec 2026), not
re-executed at this checkout.

The exact historical multi-partition and JVM-interruption commands/results
remain in [`validation/data-19-spark.md`](validation/data-19-spark.md). They
were not re-executed in this checkpoint.

## Blockers and next action

The full local end-to-end requires the pinned Mage, Spark connector/JVM,
Kafka, and PostgreSQL setup. That runtime was not provisioned or exercised
for this checkpoint. Before claiming fresh runtime parity, recreate the
isolated stack and rerun the documented four-partition and interruption
drills; review the outstanding dependency-security notes before any deployment.

## Portfolio writing angle

Explain why source order cannot be inferred across Kafka partitions, then
show how a stable raw coordinate, transaction-before-ack ordering, quarantine,
and currency-aware Gold make replay correctness measurable. State clearly
that the dataset and runtime drill are synthetic and local.

## AI assistance

AI assistance in this checkpoint was limited to organizing and writing
documentation and running the focused tests. The underlying data pipeline
implementation and historical runtime evidence are existing repository
work. A maintainer should review all claims before publishing.
