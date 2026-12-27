# Synthetic demand serving in-process benchmark

**Date:** 26 Dec 2026

**Runtime:** Python 3.12.13, macOS arm64

**Source:** deterministic 120-day synthetic demand fixture
**Command:**
`PYTHONPATH=/private/tmp/dataforge-test-bootstrap MLFLOW_DISABLE_AGENT_HINT=1 /private/tmp/dataforge-mlflow3-review/bin/python scripts/benchmark_demand_serving_inprocess.py`

The script trained and explicitly promoted a candidate in a temporary SQLite
MLflow registry, then called the authenticated WSGI demand route directly. It
measured one cold model-load request, five warmups and 60 warmed calls for one
product and one target date. No HTTP server, database, broker, source data or
remote CI was used. The temporary MLflow registry and artifacts were removed
on exit.

| Measurement | Result |
| --- | ---: |
| Cold model load plus first request | 8.038 ms |
| Warm p50 | 3.195 ms |
| Warm nearest-rank p95 | 3.973 ms |
| Warm single-process rate from p50 | 313.0 requests/s |
| Peak process RSS | 301,121,536 bytes (about 287.1 MiB) |

These values cover one in-process WSGI call path with synthetic history and a
cached local model. They do not include HTTP/network, concurrent users, service
startup, real-data loading, sustained load, PostgreSQL, Kafka, Mage, or a
production deployment. They are not an SLO or production capacity claim.

An independent rerun on 27 Dec 2026 from a fresh GitHub clone with Python
3.12.13 and `requirements.txt` plus `requirements-ml.txt` completed 60/60
requests: cold 8.360 ms, warm p50 3.170 ms, warm p95 3.917 ms, derived
single-process rate 315.5 requests/s and peak RSS 372,916,224 bytes. The
memory difference across runs reinforces that these figures are local
observations, not service capacity or a matched upstream comparison.
