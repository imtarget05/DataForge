"""Verify authenticated fraud-risk scoring and fail-closed feature validation."""
from __future__ import annotations

import io
import json
import os
import sys
from unittest.mock import patch
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault('DATAFORGE_ANALYTICS_TOKEN', 'local-e2e-risk-token')
from analytics_server import application  # noqa: E402


def request(token: str | None, payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    environ = {'REQUEST_METHOD': 'POST', 'PATH_INFO': '/v1/risk/score', 'CONTENT_LENGTH': str(len(body)),
               'CONTENT_TYPE': 'application/json', 'wsgi.input': io.BytesIO(body)}
    if token:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    response = {}
    result = b''.join(application(environ, lambda status, _headers: response.update(status=int(status.split()[0]))))
    return response['status'], json.loads(result)


def lineage_request(token: str | None, dataset_id: str) -> tuple[int, dict]:
    environ = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/lineage', 'QUERY_STRING': f'dataset_id={dataset_id}'}
    if token:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    response = {}
    result = b''.join(application(environ, lambda status, _headers: response.update(status=int(status.split()[0]))))
    return response['status'], json.loads(result)


def feature_request(token: str | None, booking_id: str) -> tuple[int, dict]:
    environ = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/features/booking', 'QUERY_STRING': f'booking_id={booking_id}'}
    if token:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    response = {}
    result = b''.join(application(environ, lambda status, _headers: response.update(status=int(status.split()[0]))))
    return response['status'], json.loads(result)


def main() -> int:
    token = os.environ['DATAFORGE_ANALYTICS_TOKEN']
    base = {'amount_cents': 750_000, 'currency_code': 'USD',
            'event_time': datetime.now(timezone.utc).isoformat(), 'booking_id': 'risk-demo-1', 'event_id': 'risk-event-1'}
    denied, _ = request(None, base)
    low_status, low = request(token, {**base, 'amount_cents': 5000})
    high_status, high = request(token, base)
    invalid_status, _ = request(token, {**base, 'currency_code': 'VND'})
    lineage_denied, _ = lineage_request(None, 'gold_daily_revenue')
    lineage_status, lineage = lineage_request(token, 'gold_daily_revenue')
    lineage_missing, _ = lineage_request(token, 'unknown')
    expected_feature = {'booking_id': 'risk-demo-1', 'features': {'paid_event_count': 1}, 'feature_version': 'booking-history-v1'}
    with patch('analytics_server._booking_feature_vector', return_value=expected_feature):
        feature_denied, _ = feature_request(None, 'risk-demo-1')
        feature_status, feature = feature_request(token, 'risk-demo-1')
    result = {'result': 'PASS', 'unauthenticated_status': denied, 'low_status': low_status,
              'low_band': low.get('risk_band'), 'high_status': high_status, 'high_band': high.get('risk_band'),
              'high_decision': high.get('decision'), 'invalid_feature_status': invalid_status,
              'versions_present': high.get('model_version') == 'rules-v1' and high.get('feature_version') == 'booking-event-v1',
              'no_automatic_block': high.get('automated_block') is False,
              'lineage_unauthenticated_status': lineage_denied, 'lineage_status': lineage_status,
              'lineage_parent': lineage.get('depends_on'), 'unknown_lineage_status': lineage_missing,
              'lineage_is_explicitly_declared': lineage.get('metadata_kind') == 'declared_pipeline_contract',
              'feature_unauthenticated_status': feature_denied, 'feature_status': feature_status,
              'feature_version': feature.get('feature_version')}
    if (denied != 401 or low_status != 200 or low.get('risk_band') != 'low' or high_status != 200 or
            high.get('risk_band') != 'review' or high.get('decision') != 'manual_review' or invalid_status != 422 or
            not result['versions_present'] or not result['no_automatic_block'] or lineage_denied != 401 or
            lineage_status != 200 or lineage.get('depends_on') != ['booking_facts'] or lineage_missing != 404 or
            not result['lineage_is_explicitly_declared'] or feature_denied != 401 or feature_status != 200 or
            feature.get('feature_version') != 'booking-history-v1'):
        result['result'] = 'FAIL'
    print(json.dumps(result))
    return 0 if result['result'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
