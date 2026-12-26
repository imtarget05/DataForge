# G03 isolated synthetic Kafka restore, 26 Dec 2026

Executed from the public DataForge source clone with an isolated Python 3.12 virtual environment containing `kafka-python==3.0.13`. `pip check` found no broken requirements. Command:

```sh
/private/tmp/df-g03-venv/bin/python -m scripts.e2e_kafka_synthetic_broker_restore
```

The command exited 0 with `result=PASS`, run ID `5a6144f25eed`. Preflight reported 1,593 MiB free in Docker, host memory pressure free 51%, swap free 789.9 MiB, and a 512 MiB rehearsal broker limit. The rehearsal seeded 10 synthetic records, copied the synthetic volume snapshot, restored a separate KRaft broker, and verified quorum, topic metadata, record SHA-256, 10 records, and consumer group offset 10. It reported no source records read, no source volume mount, no source network attachment, no connector configuration read and no source cluster mutation. The network was isolated from the source and egress NAT disabled. Peak observed rehearsal broker memory was 446.4 MiB; source broker peak CPU was 2.8%.

The script reported identity-checked cleanup of its copy and restored-broker containers, both temporary volumes and the temporary network. A separate post-run Docker inventory found no `dataforge-g03-` containers, volumes or networks. `dataforge-kafka-1` remained running.

This is a local synthetic broker snapshot rehearsal. It does **not** restore the active DataForge broker, Connect internal topics, real CDC offsets, PostgreSQL or production data. It does not measure production RTO/RPO. G03/G11 remain PARTIAL; the result only closes the isolated Kafka restore subcheck.

## Post-rehearsal source checks

A read-only GET of `http://127.0.0.1:8083/connectors/dataforge-booking-cdc/status` after cleanup returned connector `RUNNING` and one task `RUNNING`. In the existing isolated ML Python environment, `/private/tmp/dataforge-mlflow3-review/bin/python -m unittest tests.test_cdc_quality_gate -q` passed 13 tests. These tests mock database access and check the source/sink quality gate logic, including read-only repeatable-read sessions; they do not query the running source or validate live CDC after the rehearsal. No CDC replay or source mutation was performed for this follow-up.
