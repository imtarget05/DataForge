"""Exercise authenticated demand inference against disposable PostgreSQL Gold rows."""
from __future__ import annotations

import io
import json
import os
import tempfile
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import psycopg2
from fastapi.testclient import TestClient

import analytics_api
import analytics_server
from scripts.gold_ci_isolation import validated_ci_database_url
from tests.test_demand_inference import valid_manifest


def _call(product_key: int, token: str) -> tuple[str, dict]:
    body = json.dumps({'product_key': product_key}).encode()
    statuses = []
    result = b''.join(analytics_server.application({
        'PATH_INFO': '/v1/predict/demand/gold', 'REQUEST_METHOD': 'POST',
        'CONTENT_LENGTH': str(len(body)), 'wsgi.input': io.BytesIO(body),
        'HTTP_AUTHORIZATION': 'Bearer ' + token,
    }, lambda status, _headers: statuses.append(status)))
    return statuses[-1], json.loads(result)


def _call_fastapi(client: TestClient, product_key: int, token: str) -> tuple[int, dict]:
    response = client.post('/v1/predict/demand/gold', json={'product_key': product_key},
                           headers={'Authorization': 'Bearer ' + token})
    return response.status_code, response.json()


def main() -> int:
    url = validated_ci_database_url(os.environ)
    first = date(2026, 4, 17)
    with closing(psycopg2.connect(url)) as connection, connection, connection.cursor() as cursor:
        cursor.execute('CREATE SCHEMA dataforge_portfolio')
        cursor.execute('''CREATE TABLE dataforge_portfolio.demand_fixture (
            date_key date NOT NULL, product_key integer NOT NULL,
            ordered_units bigint NOT NULL, PRIMARY KEY(date_key, product_key))''')
        cursor.execute('''CREATE VIEW dataforge_portfolio.current_mart_demand_daily AS
            SELECT date_key, product_key, ordered_units
            FROM dataforge_portfolio.demand_fixture''')
        cursor.executemany('''INSERT INTO dataforge_portfolio.demand_fixture
            (date_key, product_key, ordered_units) VALUES (%s, %s, %s)''',
                           [(first + timedelta(days=day), 1, day) for day in range(14)])
    try:
        with tempfile.TemporaryDirectory(prefix='dataforge-demand-gold-ci-') as root:
            (Path(root) / 'demand_model.json').write_text(json.dumps(valid_manifest()))

            class Model:
                @staticmethod
                def predict(frame):
                    if (frame.iloc[0]['lag_1'] != 13 or frame.iloc[0]['lag_7'] != 7):
                        raise AssertionError('demand_gold_features_mismatch')
                    return [12.5]

            with patch.object(analytics_server, 'DATABASE_URL', url), \
                    patch.object(analytics_server, 'TOKEN', 'synthetic-ci-token'), \
                    patch.dict(os.environ, {'DATAFORGE_ARTIFACTS_DIR': root,
                                            'DATAFORGE_MONITORING_DB': root + '/audit.db'}), \
                    patch.object(analytics_server, '_load_verified_demand_model', return_value=Model()):
                client = TestClient(analytics_api.app)
                if _call(1, 'wrong-token')[0] != '401 Unauthorized':
                    raise AssertionError('demand_gold_auth_bypass')
                if _call_fastapi(client, 1, 'wrong-token')[0] != 401:
                    raise AssertionError('demand_gold_fastapi_auth_bypass')
                if _call(2, 'synthetic-ci-token')[0] != '422 Unprocessable Entity':
                    raise AssertionError('demand_gold_product_scope_bypass')
                if _call_fastapi(client, 2, 'synthetic-ci-token')[0] != 422:
                    raise AssertionError('demand_gold_fastapi_product_scope_bypass')
                status, result = _call(1, 'synthetic-ci-token')
                if (status != '200 OK' or result.get('data_source') != 'gold' or
                        result.get('history_end_date') != '2026-04-30' or
                        result.get('target_date') != '2026-05-01' or
                        result.get('prediction_units') != 12.5 or
                        result.get('model_version') != 1):
                    raise AssertionError('demand_gold_prediction_mismatch')
                if _call(1, 'synthetic-ci-token') != (status, result):
                    raise AssertionError('demand_gold_replay_mismatch')
                if _call_fastapi(client, 1, 'synthetic-ci-token') != (200, result):
                    raise AssertionError('demand_gold_fastapi_prediction_mismatch')
                with closing(psycopg2.connect(url)) as connection, connection, connection.cursor() as cursor:
                    cursor.execute('''DELETE FROM dataforge_portfolio.demand_fixture
                        WHERE product_key=%s AND date_key=%s''', (1, date(2026, 4, 24)))
                if _call(1, 'synthetic-ci-token')[0] != '503 Service Unavailable':
                    raise AssertionError('demand_gold_gap_not_rejected')
                if _call_fastapi(client, 1, 'synthetic-ci-token')[0] != 503:
                    raise AssertionError('demand_gold_fastapi_gap_not_rejected')
        print(json.dumps({'result': 'PASS', 'source': 'disposable_postgresql_gold',
                          'auth': 'rejected', 'product_scope': 'rejected',
                          'prediction': 'PASS', 'replay': 'stable', 'gap': 'rejected',
                          'fastapi': 'PASS'}))
    finally:
        with closing(psycopg2.connect(url)) as connection, connection, connection.cursor() as cursor:
            cursor.execute('DROP SCHEMA dataforge_portfolio CASCADE')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
