# G03 cleanup ownership mock follow-up

The G03 cleanup/ownership unit tests can now import the rehearsal module
without `kafka-python`. Kafka clients load only on broker-facing paths, and
`main()` checks for them before its first Docker command. This keeps the
mock-only cleanup tests usable in a restricted local environment without
changing rehearsal behavior or installing a dependency.

Verification in this checkout:

- `python3.12 -m unittest tests.test_kafka_synthetic_broker_restore_cleanup -q`:
  **19/19 passed**.
- `python3.12 -m py_compile scripts/e2e_kafka_synthetic_broker_restore.py
  tests/test_kafka_synthetic_broker_restore_cleanup.py
  scripts/e2e_forecast_retraining.py`: passed.
- `git diff --check`: passed.

The tests use a fully mocked Docker runner. They cover resource type, name, ID,
run labels, missing identity, fail-closed deletion, and the preflight that
returns before Docker when Kafka client loading fails. Resource-monitor tests
also cover memory-pressure and swap floors, broker memory, three consecutive
hot CPU samples, and refusal to stop a source-named container without a
matching rehearsal run label. No Docker command, container, network, volume,
broker, source topic, or consumer group was used or changed. This is only
cleanup/guard logic evidence; it does not prove live resource identity, source
isolation, restore correctness, or production RTO/RPO. The rehearsal remains
unrerun.
