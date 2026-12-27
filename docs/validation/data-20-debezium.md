# DATA-20 — local Debezium replay

> **Evidence scope:** The 22 Dec runs below read an existing topic and remain
> historical. The 27 Dec run at the end creates its own database, connector,
> Kafka topic, replication slot and warehouse schema with synthetic records;
> it does not read the existing source topic or source table.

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

## Fresh isolated source and replay, 27 Dec 2026

`scripts/e2e_isolated_debezium.py` created a randomly named source PostgreSQL
database, Debezium connector and slot, Kafka topic, and warehouse schema. It
inserted only synthetic fixture rows. The initial connector snapshot carried
two v1 rows. After the snapshot reached the isolated sink, the script added
the source `currency_code` column, then updated one USD row, inserted an EUR
row, and deleted the other USD row. Spark's available-now stream processed the
fresh WAL. Checks found `r`, `u`, `c`, `d` and tombstone operations, positive
LSNs on the non-snapshot mutations, six unique raw positions, no quarantines,
and exact final canonical values. Replaying from a second checkpoint into the
same sink left all rows and raw coordinates unchanged. Mage Gold published two
currency groups and repeated publication was stable.

The final command exited 0. An intermediate rerun found a cleanup race: the
connector had been removed but PostgreSQL still retained its inactive
replication slot, blocking database removal. The harness now waits for the
slot to become inactive and drops it before dropping the database. Final local
log `/tmp/dataforge-isolated-debezium-20261227-final.log` has SHA-256
`984d51b2733f471bfe8f26f2ca01ed45aa16e570fb6205931ed207a555371314`.

An additional isolated run altered the source with an unexpected
`upstream_note` column and inserted a seventh event. The consumer retained the
new raw coordinate, quarantined it as `additional_properties_not_allowed`,
kept canonical and Gold unchanged, and a second checkpoint replay still had
seven unique raw coordinates and one quarantine. The command exited 0 and
cleaned all temporary resources. Log:
`/tmp/dataforge-isolated-debezium-20261227-incompatible.log`, SHA-256
`fded665a26020a3a4f9a951fc91b009c012106dee886d88ca9a75ed58a848a03`.
Post-run read-only checks found zero `df-drill-` connectors, `dfdrill` topics,
`df_drill_` databases, replication slots and warehouse schemas. This proves
fresh synthetic WAL provenance, bounded replay and rejection of one unexpected
source column on one local connector and partition. It does not prove alert
delivery for incompatible schemas, multi-host recovery,
production CDC safety or production RTO/RPO.
