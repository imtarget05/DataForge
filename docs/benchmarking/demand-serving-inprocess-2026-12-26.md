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

## Continuation rerun, 27 Dec 2026

Repeated the command in the same Python 3.12.13 environment with the same
synthetic fixture, temporary SQLite MLflow registry, five warmups and 60
measured calls. No server or external data source was used. Cold model load and
first request measured 8.628 ms; warm p50 was 3.208 ms, nearest-rank p95 was
3.777 ms, and the single-process rate derived from p50 was 311.7 requests/s.
Peak process RSS was 299,794,432 bytes (about 286.0 MiB). This remains an
in-process microbenchmark, not network or concurrent capacity evidence.
