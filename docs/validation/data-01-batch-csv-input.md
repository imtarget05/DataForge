# DATA-01 local CSV batch input

## Contract

`load_booking_events` still defaults to the deterministic checked-in fixture.
It can now select a local CSV through the `input_path` argument or
`DATAFORGE_BATCH_INPUT_PATH`. The input must be a `.csv` file with the existing
`event_id`, `booking_id`, `event_type`, `amount_cents`, `currency_code`, and
`event_time` columns. The existing validator and idempotent ledger insert are
shared by fixture and caller-selected inputs. Missing files and non-CSV paths
fail before a database connection is attempted. No path or row payload is
printed.

The batch Gold exporter now refuses an empty snapshot before creating its CSV
artifact or connecting to PostgreSQL. This prevents an invalid-only first
batch or missing upstream rows from clearing previously published batch facts.
The CDC snapshot exporter has separate delete semantics and is unchanged. A
local in-process test passed 1/1 with an empty synthetic frame and verified no
artifact directory or database connection was created.

This closes the fixed-fixture selection gap for the current booking event
contract. It does not add product, customer, inventory or order-line data, and
it does not establish a production file landing zone, access control, size
limits, scheduling or source-to-Gold evidence for arbitrary input datasets.

## Local synthetic unit evidence, 26 Dec 2026

The targeted tests passed **4/4** for explicit/env path selection, explicit
argument precedence, digit-only identifier preservation, validation of a
synthetic invalid row, mock-ledger persistence of valid rows and quality
rejects, and missing-file rejection. The broader
`QualityAndAggregationTests` class passed **45/45** on the local Python 3.15.3
host, including the JSON-Schema test and a custom CSV path through a mocked
ledger connection. Mage decorators and Kafka imports used in-memory stubs
loaded from a temporary `sitecustomize.py`; database and Kafka work inside the
tests is mocked. No database, broker, Docker resource or source data was
accessed. No package was installed.

Command:

```sh
PYTHONPATH=/private/tmp/dataforge-test-bootstrap:/opt/homebrew/lib/python3.15/site-packages \
MLFLOW_DISABLE_AGENT_HINT=1 \
python3 -m unittest tests.test_quality_and_aggregation -v
```

Hosted [DataForge run 51942710012](https://github.com/imtarget05/DataForge/actions/runs/51942710012)
at `c7d6e74` passed **427/427** discovered Python unit tests, the isolated
PostgreSQL Gold/Mage bounded/full/delete/retry fixture, ML lifecycle and public
browser jobs. The Python job and workflow are still red because the strict
dependency audit reports 266 known vulnerabilities in 12 packages from the
pinned Mage dependency chain. This verifies the new batch guard under the
hosted dependency set but does not close G06 or prove a custom CSV through a
live Mage run and Gold reconciliation.
