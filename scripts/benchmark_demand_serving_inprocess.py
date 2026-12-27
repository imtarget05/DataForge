"""Measure synthetic authenticated demand serving without starting a server."""
from __future__ import annotations

import hashlib
import io
import json
import math
import os
import platform
import resource
import statistics
import sys
import tempfile
import time
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import analytics_server
from retraining import promote_candidate
from train_demand_forecast import synthetic_demand_fixture, train_candidate


def _peak_rss_bytes() -> int:
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value if platform.system() == 'Darwin' else value * 1024)


def _percentile95(samples_ms: list[float]) -> float:
    ordered = sorted(samples_ms)
    return round(ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)], 3)


def main() -> int:
    if os.environ.get('MLFLOW_TRACKING_URI'):
        raise RuntimeError('demand_benchmark_requires_isolated_tracking')
    rounds, warmups = 60, 5
    with tempfile.TemporaryDirectory(prefix='dataforge-demand-benchmark-') as root:
        fixture = synthetic_demand_fixture()
        candidate = train_candidate(fixture, Path(root), source='synthetic_fixture')
        candidate_path = Path(candidate['candidate_path'])
        digest = 'sha256:' + hashlib.sha256(candidate_path.read_bytes()).hexdigest()
        promoted = promote_candidate(
            candidate_path, 'synthetic-benchmark', None,
            acceptance_report_ref=digest)
        if promoted.get('status') != 'promoted':
            raise RuntimeError('demand_benchmark_promotion_failed')
        history_end = fixture.date_key.iloc[-1]
        request_body = json.dumps({
            'product_key': int(fixture.product_key.iloc[-1]),
            'date': (history_end + timedelta(days=1)).isoformat(),
            'history_start_date': (history_end - timedelta(days=13)).isoformat(),
            'history_end_date': history_end.isoformat(),
            'history': [int(units) for units in fixture.ordered_units.tail(14)],
        }).encode()

        def call_once() -> float:
            statuses = []

            def start_response(status, _headers):
                statuses.append(status)

            environment = {
                'PATH_INFO': '/v1/predict/demand', 'REQUEST_METHOD': 'POST',
                'CONTENT_LENGTH': str(len(request_body)),
                'wsgi.input': io.BytesIO(request_body),
                'HTTP_AUTHORIZATION': 'Bearer synthetic-demand-benchmark',
            }
            started = time.perf_counter()
            response_body = b''.join(analytics_server.application(environment, start_response))
            elapsed_ms = (time.perf_counter() - started) * 1000
            response = json.loads(response_body)
            if (statuses != ['200 OK'] or
                    response.get('model_name') != 'DataForgeDailyDemand' or
                    response.get('target_date') != (history_end + timedelta(days=1)).isoformat() or
                    type(response.get('prediction_units')) not in (int, float) or
                    not math.isfinite(response['prediction_units'])):
                raise RuntimeError('demand_benchmark_response_invalid')
            return elapsed_ms

        with patch('analytics_server.TOKEN', 'synthetic-demand-benchmark'), \
                patch.dict(os.environ, {'DATAFORGE_ARTIFACTS_DIR': root}):
            cold_start_ms = call_once()
            for _ in range(warmups):
                call_once()
            samples_ms = [call_once() for _ in range(rounds)]
        median_ms = statistics.median(samples_ms)
        report = {
            'benchmark': 'authenticated_demand_wsgi_inprocess',
            'source': 'synthetic_fixture',
            'model_name': candidate['model_name'],
            'model_version': candidate['model_version'],
            'target_date': (history_end + timedelta(days=1)).isoformat(),
            'python': platform.python_version(),
            'platform': platform.platform(),
            'rounds': rounds,
            'warmups': warmups,
            'cold_model_load_and_first_request_ms': round(cold_start_ms, 3),
            'warm_p50_ms': round(median_ms, 3),
            'warm_p95_ms': _percentile95(samples_ms),
            'warm_requests_per_second': round(1000 / median_ms, 1),
            'peak_process_rss_bytes': _peak_rss_bytes(),
            'scope': 'local WSGI call with temporary SQLite MLflow and synthetic history',
            'production_capacity_claim': False,
        }
        print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
