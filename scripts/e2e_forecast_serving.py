"""Verify authenticated forecast serving returns the registered MLflow model."""
from __future__ import annotations

import io
import json
import os
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault('DATAFORGE_ANALYTICS_TOKEN', 'local-e2e-forecast-token')
from analytics_server import application  # noqa: E402


def request(token: str | None, payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    environ = {
        'REQUEST_METHOD': 'POST', 'PATH_INFO': '/v1/predict', 'QUERY_STRING': '',
        'CONTENT_LENGTH': str(len(body)), 'CONTENT_TYPE': 'application/json',
        'wsgi.input': io.BytesIO(body),
    }
    if token:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    response = {}
    result = b''.join(application(environ, lambda status, _headers: response.update(status=int(status.split()[0]))))
    return response['status'], json.loads(result)


def main() -> int:
    token = os.environ['DATAFORGE_ANALYTICS_TOKEN']
    manifest = json.loads((ROOT / 'artifacts/forecast_model.json').read_text())
    history_frame = pd.read_csv(ROOT / 'fixtures/forecast_daily_revenue.csv')
    history = [int(value) for value in history_frame.revenue_cents.tail(14)]
    target = (date.fromisoformat(manifest['last_observed_date']) + timedelta(days=1)).isoformat()
    payload = {'date': target, 'history': history}
    unauthorized, _ = request(None, payload)
    invalid_date, _ = request(token, {'date': 'not-a-date', 'history': history})
    invalid_history, _ = request(token, {'date': target, 'history': history[:-1]})
    status, prediction = request(token, payload)
    result = {
        'result': 'PASS', 'unauthorized_status': unauthorized,
        'invalid_date_status': invalid_date, 'invalid_history_status': invalid_history,
        'prediction_status': status, 'prediction_cents': prediction.get('prediction_cents'),
        'model_name': prediction.get('model_name'), 'model_version': prediction.get('model_version'),
        'feature_version': prediction.get('feature_version'),
        'registered_run_match': prediction.get('run_id') == manifest['run_id'],
        'target_date': prediction.get('target_date'),
    }
    if not (unauthorized == 401 and invalid_date == 422 and invalid_history == 422 and status == 200
            and prediction.get('model_name') == manifest['model_name']
            and prediction.get('model_version') == manifest['model_version']
            and prediction.get('feature_version') == manifest.get('feature_version')
            and result['registered_run_match'] and prediction.get('target_date') == target
            and isinstance(prediction.get('prediction_cents'), int) and prediction['prediction_cents'] >= 0):
        result['result'] = 'FAIL'
        print(json.dumps(result))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
