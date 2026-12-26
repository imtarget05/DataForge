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

This closes the fixed-fixture selection gap for the current booking event
contract. It does not add product, customer, inventory or order-line data, and
it does not establish a production file landing zone, access control, size
limits, scheduling or source-to-Gold evidence for arbitrary input datasets.

## Local synthetic unit evidence, 26 Dec 2026

The targeted tests passed **4/4** for explicit/env path selection, explicit
argument precedence, digit-only identifier preservation, validation of a
synthetic invalid row, mock-ledger persistence of valid rows and quality
rejects, and missing-file rejection. The broader
`QualityAndAggregationTests` class passed **44/44** with the one
JSON-Schema-library test excluded. The available Python environments do not
contain the `jsonschema` distribution, so that one test could not be executed;
no package was installed. Mage decorators were identity stubs loaded from a
temporary `sitecustomize.py`; Kafka and database interactions in the class are
mocked. No database, broker, Docker resource or source data was accessed.

A separate Python 3.15.3 run used the host `jsonschema` installation, Kafka
from an isolated local Python path, and in-memory Mage decorator stubs. It
passed the complete `tests.test_quality_and_aggregation` module **45/45**,
including the JSON-Schema test and a custom CSV path through a mocked ledger
connection. This adds local coverage, while hosted CI on
the committed source is the dependency-accurate verification.

Command for the passing class subset:

```sh
PYTHONPATH=/private/tmp/dataforge-test-bootstrap:/private/tmp/df-g03-venv/lib/python3.12/site-packages:/private/tmp/dataforge-full-venv/lib/python3.12/site-packages \
MLFLOW_DISABLE_AGENT_HINT=1 \
/private/tmp/dataforge-mlflow3-review/bin/python -c 'import unittest; from tests.test_quality_and_aggregation import QualityAndAggregationTests; names=[name for name in dir(QualityAndAggregationTests) if name.startswith("test_") and name != "test_cdc_json_schemas_match_legacy_v1_and_versioned_v2_validator_rules"]; suite=unittest.TestSuite(QualityAndAggregationTests(name) for name in names); result=unittest.TextTestRunner(verbosity=2).run(suite); raise SystemExit(not result.wasSuccessful())'
```
