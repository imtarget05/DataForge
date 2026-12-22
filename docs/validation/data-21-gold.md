# DATA-21 · Full snapshot check

Run from the DataForge root against the local synthetic warehouse.

```sh
docker exec -i dataforge-postgres-1 sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d dataforge_warehouse' < scripts/check_gold_contract.sql
.venv/bin/python -m unittest discover -s tests
```

The read-only statement independently ranks canonical events and compares both directions with EXCEPT ALL. The observed 35 facts and 4 UTC date/currency groups had zero differences, missing dates or invalid Gold rows. Source max updated_at was 2026-12-21 05:06:57.114714 UTC. stale_24h was true for the oldest Gold row. This diagnostic threshold includes historical rows and does not establish pipeline lag or a breached SLA. Local discovery passed 367 tests.

Require nonempty expected fixtures and zero discrepancy counts. Inspect values, since psql exit status alone only confirms query execution. Publication rollback, schema evolution, window manifests, freshness policy and hosted CI remain separate checks.

## Full publication transaction

Run `.venv/bin/python -m scripts.e2e_gold_publication` with initdb and pg_ctl on PATH. The test starts a disposable PostgreSQL cluster with TCP disabled in a private temporary directory. The real exporter committed one synthetic 100-cent snapshot with a cdc-gold-v1 manifest, date range, grain, lineage and source watermark. A one-cent discrepancy, missing booking and bigint-to-numeric source change each failed before commit. A fresh connection found exactly the original fact, Gold amount and one manifest. Local discovery passed 367 tests after the change.

Deploy gold_publication.py and scripts/check_gold_contract.sql with the exporter. The application role needs permission to create the manifest table. A full run may fail if canonical events advance after extraction. Re-extract before retrying. See bounded replay evidence below.

## Bounded replay and Mage CLI

Run `.venv/bin/python -m scripts.e2e_gold_publication --mage` from the repository root. The fixture uses a private PostgreSQL socket and a temporary copy of the pipeline with an isolated Mage home. No active warehouse or scheduler is used.

The exporter takes a transaction advisory lock before reading old grains. The SQL checks booking membership against canonical events in the UTC window, ranks their complete history, and reconciles old and new groups including peers. The transaction records replay dates separately from resulting Gold dates. The database role needs ALTER permission for the original manifest table.

A Dec 21 booking moved to Dec 22 from USD to EUR. Missing, incorrect and out-of-scope input failed. Retrying the valid window retained one EUR group at 500 cents. Mage CLI passed all four calls with block tests enabled. The bounded run retained that group, the full run added the unrelated 999 USD cents, and the Dec 24 tombstone and retry each left one group at 999 cents. Seven accepted runs produced seven manifests, five bounded. Cross-currency sums in this fixture are only checksums. Discovery passed 367 tests. Concurrent writer load, production retention, freshness SLA and the exact weekly schedule remain unverified.

## Concurrent publication

The same --mage command now also launches four independent Python workers. While a separate transaction held the publication lock, pg_locks showed four distinct waiting backends. After release, two full snapshots and one bounded replay committed. A second bounded writer with a one-cent mismatch rolled back. The final state contained one 999-cent USD fact and one matching Gold group, with ten manifests including six bounded. This is a contention check on a tiny fixture, not a capacity measurement.
