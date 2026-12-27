"""Measure synthetic daily-frame validation and feature construction in-process."""
from __future__ import annotations

import json
import math
import platform
import resource
import statistics
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from train_forecast import _prepare_forecast_frame, feature_rows


def _peak_rss_bytes() -> int:
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value if platform.system() == 'Darwin' else value * 1024)


def _summarize(samples_ms: list[float], input_rows: int) -> dict:
    if (type(input_rows) is not int or input_rows <= 0 or not samples_ms or
            any(type(value) not in (int, float) or not math.isfinite(value) or value <= 0
                for value in samples_ms)):
        raise ValueError('invalid_benchmark_samples')
    ordered = sorted(samples_ms)
    median_ms = statistics.median(samples_ms)
    p95_index = max(0, math.ceil(0.95 * len(samples_ms)) - 1)
    return {
        'round_ms': [round(value, 3) for value in samples_ms],
        'p50_ms': round(median_ms, 3),
        'p95_ms': round(ordered[p95_index], 3),
        'throughput_rows_s': round(input_rows / (median_ms / 1000), 1),
    }


def _measure(size: int, rounds: int, warmup_rounds: int) -> dict:
    if (type(size) is not int or size < 30 or type(rounds) is not int or rounds < 1 or
            type(warmup_rounds) is not int or warmup_rounds < 0):
        raise ValueError('invalid_benchmark_configuration')
    frame = pd.DataFrame({
        'event_date': pd.date_range('2026-01-01', periods=size, freq='D'),
        'revenue_cents': ((np.arange(size, dtype=np.int64) * 7919) % 2_000_000) + 10_000,
        'currency_code': 'USD',
    })
    for _ in range(warmup_rounds):
        validated = _prepare_forecast_frame(frame)
        feature_rows(validated)
    samples_ms = []
    cpu_samples_ms = []
    output_rows = 0
    for _ in range(rounds):
        started = time.perf_counter()
        cpu_started = time.process_time()
        validated = _prepare_forecast_frame(frame)
        features = feature_rows(validated)
        cpu_samples_ms.append((time.process_time() - cpu_started) * 1000)
        samples_ms.append((time.perf_counter() - started) * 1000)
        output_rows = len(features)
    if output_rows != size - 14:
        raise RuntimeError('forecast_feature_row_count_mismatch')
    cpu_summary = _summarize(cpu_samples_ms, size)
    return {
        'input_rows': size,
        'output_rows': output_rows,
        **_summarize(samples_ms, size),
        'cpu_p50_ms': cpu_summary['p50_ms'],
        'cpu_p95_ms': cpu_summary['p95_ms'],
        'cpu_to_wall_ratio': round(sum(cpu_samples_ms) / sum(samples_ms), 3),
    }


def main() -> None:
    rounds = 30
    warmup_rounds = 3
    report = {
        'benchmark': 'synthetic_forecast_frame_validate_and_features',
        'host_platform': platform.platform(),
        'python': platform.python_version(),
        'pandas': pd.__version__,
        'numpy': np.__version__,
        'rounds_per_size': rounds,
        'warmup_rounds_per_size': warmup_rounds,
        'peak_process_rss_bytes': None,
        'results': [_measure(size, rounds, warmup_rounds) for size in (10_000, 50_000)],
    }
    report['peak_process_rss_bytes'] = _peak_rss_bytes()
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
