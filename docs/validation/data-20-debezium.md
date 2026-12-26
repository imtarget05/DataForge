# DATA-20 — local Debezium replay

> **Current execution restriction (2026-12-22):** The commands and runtime
> results below are historical evidence only. Do not execute them in the
> current session. The user prohibited rehearsal reruns and any create, delete,
> stop, or change of Docker/stack resources. Source database records and broker
> contents must not be read/exported unless source identity and synthetic-data
> safety are independently verified; they are not verified for a new run here.
> No volume may be copied or mounted. Only read-only readiness checks are
> allowed, and no new software may be installed or downloaded.

Use the Java, Python and connector setup in [DATA-19](data-19-spark.md) and the running local Compose services.

    SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH=/tmp/dataforge-e2a4-spark .venv/bin/python -m scripts.e2e_spark_debezium
    .venv/bin/python -m unittest discover -s tests

On 2026-12-22 the source connector and its task reported RUNNING. The initial replay mismatched all 19 source rows. The retained PostgreSQL images contain updated_at and some have currency_code without schema_version. The consumer now strips the database metadata from the validation copy and infers v2 for the currency-bearing PostgreSQL layout only for public.booking_events. Raw envelopes retain their original fields.

After the change, both commands exited 0. Spark replayed dataforge.public.booking_events twice using independent checkpoints against one disposable PostgreSQL schema. All 19 source events matched active canonical values including timestamp, amount and currency. The snapshot and counts were stable with 1,443 unique raw positions, 923 version rows, 81 quarantines and 437 deleted canonical records. Full local discovery passed 356 tests.

The topic contains synthetic history beyond the current source table. This verifies inclusion of every source row and replay stability. It does not establish exclusive source provenance, fresh WAL delivery, or migration of previously rejected rows in the existing warehouse. A separate rebuild is needed for old positions because the ledger rejects duplicate coordinates.

## Fresh WAL follow-up

    SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH=/tmp/dataforge-e2a4-spark .venv/bin/python -m scripts.e2e_spark_debezium --fresh

With the same local connector variables, this command exited 0 on 2026-12-22. A unique synthetic EUR event was inserted for 125 cents, updated to 250 and deleted. The harness checked the corresponding canonical row after each source commit, positive Debezium LSNs for c/u/d and the Kafka tombstone after deletion. The fixture row was removed. Four raw positions remain in local Kafka history by design.

The original 19 source rows matched. Full replay into the same isolated warehouse from a second checkpoint retained identical canonical state and counts of 1,447 raw coordinates, 926 versions, 81 quarantines and 438 deleted records. This extends the earlier retained-topic check to new WAL delivery on the local single partition. No shared warehouse was rebuilt.

## In-process contract recheck, 26 Dec 2026

Using only packages already present in two DataForge Python 3.12 environments,
`PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages
/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_booking_image tests.test_pipeline_run_migration -q` passed **4/4**.
These tests cover known booking-image normalization/rejection and the pipeline
run ledger migration using mocked database connections. They did not connect
to PostgreSQL or Kafka, read any source records, run Spark/Debezium, or mutate
Docker resources; DATA-20's live CDC acceptance remains historical evidence.
