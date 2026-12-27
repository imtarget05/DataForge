# DataForge in-process forecast feature benchmark

**Date:** 2026-12-22  
**Host:** macOS 27.3, arm64  
**Runtime:** Python 3.12.13, pandas 2.3.3, NumPy 1.26.4  
**Command:** `.venv/bin/python scripts/benchmark_forecast_features_inprocess.py`

The benchmark uses deterministic synthetic daily revenue rows. Each round
validates the frame with `_prepare_forecast_frame` and constructs past-only
features with `feature_rows`. It uses three warmup rounds and 30 measured rounds
per size, and reports the median and nearest-rank p95. This is still a short
local microbenchmark.

| Input rows | Feature rows | p50 per round | p95 per round | Median input rows/s |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 9,986 | 37.937 ms | 38.955 ms | 263,597.2 |
| 50,000 | 49,986 | 159.324 ms | 324.368 ms | 313,826.8 |

Peak process RSS was 200,916,992 bytes (about 191.6 MiB). This includes the
Python process, imported libraries and input frames; it is not incremental
operation memory. The 30 measured rounds per size are useful as a reproducible
local code-path measurement only. The table above is a previously recorded
run; the latest continuation rerun is reported below. Measurements differ
between runs, which indicates run-to-run or host contention variance on this
developer machine. No throttling or concurrent workload attribution was
performed.
It does not measure API latency, sustained
throughput, concurrency, Kafka, PostgreSQL, Mage, resource isolation or
production capacity/SLO. The round samples are emitted by the script as JSON;
each summary records median and nearest-rank p95 from that run.

Latest rerun during the continuation on 2026-12-22 produced:

| Input rows | Feature rows | p50 per round | p95 per round | Median input rows/s |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 9,986 | 37.946 ms | 38.523 ms | 263,534.8 |
| 50,000 | 49,986 | 148.508 ms | 168.765 ms | 336,681.4 |

Peak process RSS was 220,348,416 bytes (about 210.1 MiB). Samples included
visible outliers (239.398 ms at 50k), so the nearest-rank p95 and median should
be read as a noisy local microbenchmark. This rerun does not change its scope:
the repository still lacks per-service CPU/RAM profiling and representative
load/resource evidence; G07/G08 remain partial.

## Latest isolated rerun, 26 Dec 2026

Ran the same synthetic in-process command in the existing Python 3.12.13
environment with pandas 2.3.3 and NumPy 2.5.5. It used three warmups and 30
measured rounds at each size. No database, broker, Mage process or server was
started.

| Input rows | Feature rows | p50 per round | p95 per round | Median input rows/s |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 9,986 | 37.773 ms | 38.601 ms | 264,741.4 |
| 50,000 | 49,986 | 148.721 ms | 231.551 ms | 336,199.2 |

Peak process RSS was 220,348,416 bytes (about 210.1 MiB). The 50k sample had
two visible slow rounds (231.551 ms and 263.216 ms); the nearest-rank p95 is
therefore sensitive to this small sample and host contention. This remains a
microbenchmark of validation and feature construction only. No matched
upstream baseline, service-level resource profile, sustained throughput or
representative workload was measured; G07/G08 remain partial.

## Continuation rerun, 26 Dec 2026 — Python 3.15

The same deterministic synthetic workload ran locally with Python 3.15.3,
pandas 3.1.1 and NumPy 2.5.4. It used three warmups and 30 measured rounds
for each size. No database, broker, Mage process or server was started.

| Input rows | Feature rows | p50 per round | p95 per round | Median input rows/s |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 9,986 | 35.216 ms | 35.846 ms | 283,965.4 |
| 50,000 | 49,986 | 165.999 ms | 200.258 ms | 301,207.5 |

Peak process RSS was 230,653,952 bytes (about 220 MiB). The 50k sample had
slow outliers, and these results use a different Python/pandas runtime from
the earlier table, so they are not a controlled before/after comparison. This
remains a local revenue-feature microbenchmark; it does not measure the
portfolio demand path, API, broker, database, Mage, concurrency or production
capacity/SLO.

## Continuation rerun, 26 Dec 2026 — Python 3.12

The existing Python 3.12.13 environment with pandas 2.3.3 and NumPy 2.5.5
was rerun with the same three warmups and 30 measured rounds per size. No
database, broker, Mage process or server was started.

| Input rows | Feature rows | p50 per round | p95 per round | Median input rows/s |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 9,986 | 38.243 ms | 39.035 ms | 261,484.6 |
| 50,000 | 49,986 | 154.897 ms | 217.941 ms | 322,794.9 |

Peak process RSS was 225,427,456 bytes (about 215 MiB). The 50k sample has
several slow rounds, so p95 is noisy. This measures only daily revenue frame
validation and feature construction; it is not demand forecasting or a
service-level capacity result.

An independent Python 3.12 rerun preserved its
[`raw samples`](forecast-features-py312-20261226.json): 10k rows p50/p95
36.040/37.821 ms, 50k rows 145.195/160.440 ms, and peak process RSS
224,837,632 bytes. The difference between local runs reinforces the limited
scope and noise of this microbenchmark.

The raw JSON from an independent rerun on the same Python 3.15 runtime is
[`forecast-features-py315-20261226.json`](forecast-features-py315-20261226.json):
10k rows measured p50 35.411 ms and p95 36.137 ms; 50k rows measured p50
165.853 ms and p95 184.199 ms. Peak process RSS was 226,787,328 bytes.
The variation between runs confirms that this is not a stable service
throughput or capacity measurement.

## Continuation rerun, 26 Dec 2026 — Python 3.12

Reran the checked-in microbenchmark in the existing Python 3.12.13 environment
with pandas 2.3.3 and NumPy 2.5.5, using three warmups and 30 measured rounds
per size. The command was
`PYTHONPATH=/private/tmp/dataforge-test-bootstrap
/private/tmp/dataforge-mlflow3-review/bin/python
scripts/benchmark_forecast_features_inprocess.py`. No service or data source
was started.

| Input rows | Feature rows | p50 per round | p95 per round | Median input rows/s |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 9,986 | 37.869 ms | 38.558 ms | 264,070.9 |
| 50,000 | 49,986 | 147.767 ms | 171.232 ms | 338,370.7 |

Peak process RSS was 221,642,752 bytes (about 211.3 MiB). The 50k run had one
228.039 ms outlier beyond the nearest-rank p95. This remains a noisy synthetic
revenue-feature microbenchmark; it does not measure demand inference, API load,
CDC throughput, concurrency or production capacity. G07/G08 remain partial.
