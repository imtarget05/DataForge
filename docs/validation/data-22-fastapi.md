# DATA-22 — partial validation

Run from the DataForge root with the project Python 3.12 environment and httpx 0.29.0 for TestClient. Set DATAFORGE_DATABASE_URL, DATAFORGE_ANALYTICS_TOKEN and DATAFORGE_ANALYTICS_TENANT for a single tenant with its own isolated warehouse. Use a different warehouse and token for each deployment. The optional tenant filter checks the configured name. Shared tables containing multiple tenants are unsupported.

    .venv/bin/python -m uvicorn analytics_api:app --host 127.0.0.1 --port 6791
    .venv/bin/python -m unittest discover -s tests
    .venv/bin/python -m scripts.e2e_gold_fastapi

The suite exited 0 with 348 tests in the active checkout. The isolated database check exited 0 with pages of 2, 2 and 1 and exact amounts 100 through 104. It requires the local dataforge-postgres-1 sandbox mapped to 55433 and creates and removes a random schema. A separate direct comparison matched the current public Gold table for USD and EUR, one row each. Tests used ASGI TestClient. Browser validation, deployed isolation and persisted request outcomes remain open.

## Follow-up on the changing local checkout

- NODE_PATH=../portfolio-site/node_modules .venv/bin/python -m scripts.e2e_gold_browser exited 0. Local Chrome used the authenticated dashboard via loopback Uvicorn. USD and EUR each matched one PostgreSQL row by date, currency and amount.
- .venv/bin/python -m scripts.e2e_gold_fastapi exited 0. An exclusive lock on the isolated fixture caused HTTP 503 at a configured SQL timeout of 150 ms. Release restored HTTP 200. A different tenant returned 403. A separate SQLite connection matched all three request IDs and statuses. The outcome table retains the last 10,000 records in DATAFORGE_MONITORING_DB. Put this file on durable storage when deploying.
- The dedicated FastAPI unit test passed including audit failure handling. A subsequent full discovery ran 348 tests with seven failures and one error in runtime lineage during concurrent edits to analytics_server.py and tests/test_lineage_manifest.py. The earlier green run applies only to its earlier checkout. Recheck the lineage contract before release.

The next checkout passed 44 lineage tests and 350 tests overall using .venv/bin/python -m unittest discover -s tests. Concurrent edits to lineage were present. This result covers the local working tree.

## In-process API and dashboard recheck, 26 Dec 2026

With the existing Kafka client exposed through `PYTHONPATH`,
`PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages
MLFLOW_DISABLE_AGENT_HINT=1 /private/tmp/dataforge-mlflow3-review/bin/python
-m unittest tests.test_analytics_request_validation -q` passed **60/60**.
`/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_dashboard_pagination tests.test_dashboard_shell -q` passed **2/2**.
These tests use in-process request clients, mocks and local JavaScript checks;
they did not start a web server or connect to a warehouse. Browser rendering,
deployed tenant isolation and persisted request outcomes remain separate
acceptance evidence.

The separate `tests.test_fastapi_gold` suite was not included in this recheck:
the available ML-only environment has Starlette 1.11, whose `TestClient`
requires the absent `httpx2` package. The project requirements environment is
not present locally, so this is an environment limitation rather than evidence
about the pinned project FastAPI/Starlette combination.
