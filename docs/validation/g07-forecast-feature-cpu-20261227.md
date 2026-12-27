# G07 forecast feature CPU follow-up — 27 Dec 2026

Ran `.venv/bin/python scripts/benchmark_forecast_features_inprocess.py`
on the current synthetic deterministic frame, with 3 warmups and 30 measured
rounds per size. The machine-readable [raw report](../evidence/feature-benchmark-cpu-20261227.json)
has SHA-256 `47307b95bd7ecb954744dfbf877e5e99ead796428530d2009214fa1678c28bf1`.
The focused benchmark contract tests passed 3/3.

| Input rows | Wall p50 / p95 ms | Process CPU p50 / p95 ms | Median throughput rows/s |
| ---: | ---: | ---: | ---: |
| 10,000 | 37.745 / 39.718 | 37.586 / 39.046 | 264,938.5 |
| 50,000 | 146.980 / 165.671 | 146.346 / 164.665 | 340,183.3 |

Peak process RSS for the command was 212,500,480 bytes. CPU values use
`time.process_time()` around the validation and feature-construction call;
they are CPU time for this process, not host CPU percentage. The run excludes
PostgreSQL, Mage, Kafka, HTTP, cold startup and downstream model inference.
No matched upstream baseline, sustained-load test or deployment cost was
measured, so G07 remains PARTIAL.
