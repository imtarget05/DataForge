# DATA-19 local Spark validation

> **Evidence scope:** The 22 Dec runs below are historical. A new isolated
> single-partition rerun on 27 Dec is recorded at the end of this page. Neither
> run proves multi-partition scale or production recovery.

Use the existing Python 3.12 DataForge environment, JDK 17 and local Compose Kafka and PostgreSQL warehouse. The current launcher requires a local Kafka connector JAR. The initial run populated the Ivy cache with spark-sql-kafka-0-10_2.12 3.5.6 and its dependencies. Set the driver class path to a directory containing only the reviewed dependency set. The driver binds locally for this drill. The fixture creates a unique single-partition topic and two temporary warehouse schemas. It removes these objects when the drill exits normally.

    .venv/bin/python -m pip install --target /tmp/dataforge-e2a4-spark -r requirements-spark.txt
    export SPARK_KAFKA_CONNECTOR_JAR="$HOME/.ivy2/jars/org.apache.spark_spark-sql-kafka-0-10_2.12-3.5.6.jar"
    export PYSPARK_SUBMIT_ARGS="--driver-class-path $HOME/.ivy2/jars/* pyspark-shell"
    SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH=/tmp/dataforge-e2a4-spark .venv/bin/python -m scripts.e2e_spark_cdc

The initial direct Spark drill exited 0. Both paths consumed 10,000 paid events followed by an earlier date correction, a delete, a duplicate business event and invalid JSON. The resumed query used the original checkpoint and produced batch IDs 0, 1 and 2 across the two starts. Each warehouse held 10,004 raw coordinates and one quarantine. The remaining daily totals were 350 cents for one record and 999,800 cents for 9,998 records.

For separate runs configure SPARK_KAFKA_BOOTSTRAP, SPARK_CDC_TOPIC and SPARK_WAREHOUSE_DSN in the process environment. Use one isolated warehouse per source and initialize the CDC tables and version history using the existing CDC setup. Run mage run . spark_cdc_batch --test for batch. For the bounded available-now stream set SPARK_CHECKPOINT to a persistent directory dedicated to this source and run python -m scripts.spark_cdc. Never share a checkpoint across sources or concurrent queries.

Spark reads Kafka and orders each partition before a driver-side iterator applies the existing PostgreSQL sink. The drill checks Silver daily totals by SQL. This covers a synthetic booking CDC envelope on one broker. Multi-partition scaling, independent JVM crash recovery, materialized Gold refresh and live Debezium capture require separate evidence.

The Mage-backed rerun using the environment above exited 0 on 2026-12-22. Mage reported 1/1 block test passed and pipeline completed. The harness asserted one batch completion and stream batches 0, 1, 2, with identical expected daily totals, raw counts and quarantine counts. The first Mage invocation without the local connector path failed before batch ingestion. Full local unittest discovery passed 352/352. No hosted CI result is implied.

## In-process Spark contract recheck, 26 Dec 2026

With the already-installed Kafka client exposed through `PYTHONPATH`,
`PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages
/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_spark_cdc_contract tests.test_spark_cdc_run_contract -v` passed
**4/4**. Fake Spark objects verified the existing local connector JAR guard,
bounded available-now options, partition/offset ordering, and that the batch
completion marker is written only after all rows persist successfully. No
PySpark, JVM, Kafka broker, PostgreSQL connection or real checkpoint was used;
the DATA-19 runtime acceptance above remains historical evidence.

## JVM interruption and Gold recovery, 2026-12-22

The extended command above exited 0 after two harness corrections. The first attempt raced Py4J shutdown, and the second allowed buffered rows to continue after JVM termination. The final harness stops iteration at the injected fault and verifies the child JVM exit signal, 10,001 durable raw positions and no batch 2 commit before resuming.

Mage initially materialized 10,000 bookings and 1,000,000 cents. After restart, the corrected prior day had 350 cents and the second day had 999,800 cents. Batch, recovered stream and repeated Mage refresh matched across 9,999 facts (f422c17ce425c3aeb2dfb68954761ed3) and two Gold rows (578847cdd704fa1692a4c2a1ed4e7847). These are deterministic SQL comparison fingerprints. This supersedes the earlier JVM and Gold limitations for the single-partition drill. See [DATA-20](data-20-debezium.md) for the separate retained Debezium topic replay.

## Current isolated rerun, 27 Dec 2026

Installed the pinned PySpark 3.5.6 into a fresh `/tmp` target because the old
target lacked `pyspark/sql/session.py`. The first runtime attempt reached Mage
but failed importing `gold_publication`: `python -m scripts.e2e_spark_cdc`
adds the repository root to the parent process path, while the Mage child did
not inherit it when `PYTHONPATH` named only PySpark. The harness now appends
the resolved repository root to each child process's `PYTHONPATH`.

The second run of `SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH=/tmp/dataforge-spark-20261227
.venv/bin/python -m scripts.e2e_spark_cdc`, with the reviewed Kafka connector
JAR and driver class path described above, exited **0**. The log showed initial
Gold completion; the deliberately killed JVM left offset 10000 durable without
checkpoint batch 2; the resumed stream recorded batch IDs 0, 1, 2. Mage's
batch and Gold checks passed. Both paths and a repeat Gold refresh matched
9,999 facts and two Gold rows with the same fingerprints above. The local raw
log is `/tmp/dataforge-spark-current-20261227-rerun.log` (SHA-256
`0965ea8b06e5a74b58ca945af235babb5ca4c69c8c7448876e40090ab6f60c72`);
it is not published because third-party logs may contain local runtime paths.
After exit, Kafka had zero `spark_` topics and PostgreSQL had zero `spark_`
schemas. That run established only single-partition synthetic correctness;
the separate four-partition check follows below.

## Four-partition mixed-currency parity, 27 Dec 2026

`scripts/e2e_spark_multipartition.py` created a unique four-partition Kafka
topic and isolated batch/stream PostgreSQL schemas, then published 4,000 v2
USD/EUR paid events explicitly across all four partitions. The available-now
stream processed those events, then processed a second wave with a seven-day
late USD correction, one-day late EUR correction, delete, cross-partition
event-key movement, keyed tombstone and malformed JSON. The batch path read
the complete topic. Both paths had 4,006 raw coordinates and quarantined the
malformed JSON and ambiguous cross-partition event. SQL verified the four
source-partition counts, quarantine reasons and exact canonical totals.

The same Mage mart pipeline produced 3,999 facts and four Gold groups for each
path, and repeated stream Gold publication was stable. Fact fingerprint:
`92de35e9f3a0f836b5036401c009cabf`; Gold fingerprint:
`3071a3267c1ce6f40f9d7ac762560659`. The command exited 0; local raw log
`/tmp/dataforge-spark-multi-20261227.log` has SHA-256
`a48ffc010926be455a6a39358198da16713aed29715fe6e4852d55e076f08512`.
Post-run checks found no remaining `spark_multi_` topic or schema. This proves
bounded four-partition correctness, not production throughput, concurrent
workers, a multi-partition JVM crash, or external-source recovery.
