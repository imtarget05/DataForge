# Read-only analytics entry point, local verification

`public_analytics_server.py` exposes only `GET /`, `/health`, `/healthz`,
`/readyz`, and the authenticated revenue, quality, portfolio-mart and freshness
queries. Requests to pipeline replay, model, risk and prediction routes are
rejected before reaching the full `analytics_server.application`. The existing
bearer token and PostgreSQL query authorization still apply. The process does
not start Mage or a Kafka broker, but revenue freshness checks read Kafka lag
through `kafka-python` when the private broker is reachable.

The separate `requirements-public-api.txt` contains `psycopg2-binary==2.9.10`
and `kafka-python==3.0.13`. A fresh Python 3.12 environment installed those
packages, passed `pip check`, and `pip-audit 2.10.1 -r
requirements-public-api.txt` reported no known vulnerabilities. This audit is
limited to that public process. The Mage runtime's 266 findings and ML
environment's Pillow finding remain open.

On the local synthetic `dataforge_warehouse`, the additive
`scripts/migrate_pipeline_run_pipelines.py` migration supplied the existing
pipeline ledger's missing `failure_kind` column. A local Mage
`portfolio_marts --test` run published the synthetic mart views. Then:

```sh
DATAFORGE_DATABASE_URL=postgresql://...@127.0.0.1:55433/dataforge_warehouse \
  /path/to/public-api-python -m scripts.e2e_public_analytics_live
```

returned `PASS`: root, health, readiness, USD revenue, quality and portfolio
marts each returned 200; revenue without a token returned 401; replay POST and
model GET each returned 404. The smoke process was terminated after the run.
Focused route allowlist tests passed in the minimal environment. Hosted CI has
a separate `public-analytics` job for the dependency audit and allowlist test;
the local database smoke is not run on that hosted job.

This is a single-host read-only entry point backed by a local synthetic
warehouse and broker. It is not deployed publicly. A public URL still needs a
durable private warehouse, restricted network path, secrets, spend controls,
external smoke tests and rollback proof. The standard-library WSGI server is
not a production concurrency benchmark. No CV link should imply the public
Pages preview is this backend.
