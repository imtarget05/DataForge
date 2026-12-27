"""Gold-backed one-day demand inference contracts with synthetic data."""
from __future__ import annotations

import io
import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import analytics_server
from demand_inference import parse_gold_demand_rows
from tests.test_demand_inference import valid_manifest


def gold_rows():
    first = date(2026, 4, 17)
    return [(first + timedelta(days=day), day) for day in reversed(range(14))]


def call_gold(payload, token='synthetic-token'):
    raw = json.dumps(payload).encode()
    statuses = []
    environ = {
        'PATH_INFO': '/v1/predict/demand/gold', 'REQUEST_METHOD': 'POST',
        'CONTENT_LENGTH': str(len(raw)), 'wsgi.input': io.BytesIO(raw),
    }
    if token is not None:
        environ['HTTP_AUTHORIZATION'] = 'Bearer ' + token
    body = b''.join(analytics_server.application(
        environ, lambda status, _headers: statuses.append(status)))
    return statuses[-1], json.loads(body)


class GoldDemandTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='dataforge-gold-demand-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / 'demand_model.json').write_text(json.dumps(valid_manifest()))

    def test_history_requires_fourteen_consecutive_nonnegative_labels(self):
        target, first, end, history = parse_gold_demand_rows(
            gold_rows(), date(2026, 4, 30))
        self.assertEqual((target, first, end),
                         (date(2026, 5, 1), date(2026, 4, 17), date(2026, 4, 30)))
        self.assertEqual(history, list(range(14)))
        cases = [gold_rows()[:-1],
                 [(date(2026, 4, 29), 13), *gold_rows()[1:]],
                 [(gold_rows()[0][0], -1), *gold_rows()[1:]]]
        for rows in cases:
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                parse_gold_demand_rows(rows, date(2026, 4, 30))
        with self.assertRaisesRegex(ValueError, 'stale'):
            parse_gold_demand_rows(gold_rows(), date(2026, 5, 1))

    def test_auth_and_product_scope_precede_gold_query(self):
        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': str(self.root)}), \
                patch('analytics_server._demand_gold_rows') as query:
            self.assertEqual(call_gold({'product_key': 1}, token=None)[0],
                             '401 Unauthorized')
            self.assertEqual(call_gold({'product_key': True})[0],
                             '422 Unprocessable Entity')
            self.assertEqual(call_gold({'product_key': 2147483648})[0],
                             '422 Unprocessable Entity')
            self.assertEqual(call_gold({'product_key': 2})[0],
                             '422 Unprocessable Entity')
        query.assert_not_called()

    def test_serves_model_identity_from_gold_and_fails_closed_on_bad_history(self):
        class Model:
            @staticmethod
            def predict(frame):
                self.assertEqual(frame.iloc[0]['lag_1'], 13)
                self.assertEqual(frame.iloc[0]['lag_7'], 7)
                return [12.5]

        with patch('analytics_server.TOKEN', 'synthetic-token'), \
                patch.dict('os.environ', {'DATAFORGE_ARTIFACTS_DIR': str(self.root)}), \
                patch('analytics_server._demand_gold_rows', return_value=gold_rows()) as query, \
                patch('analytics_server._load_verified_demand_model', return_value=Model()):
            status, body = call_gold({'product_key': 1})
            self.assertEqual(status, '200 OK')
            self.assertEqual((body['data_source'], body['history_end_date'],
                              body['target_date'], body['prediction_units']),
                             ('gold', '2026-04-30', '2026-05-01', 12.5))
            self.assertEqual((body['model_version'], body['run_id']),
                             (1, 'synthetic-run-1'))
            query.return_value = gold_rows()[:-1]
            self.assertEqual(call_gold({'product_key': 1})[0],
                             '503 Service Unavailable')
        query.assert_called_with(1)

    def test_gold_sql_binds_product_and_uses_read_only_timeout(self):
        class Cursor:
            calls = []

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def execute(self, sql, params=None):
                self.calls.append((sql, params))

            def fetchall(self):
                return gold_rows()

        class Connection:
            def __init__(self):
                self.query = Cursor()
                self.closed = False

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def cursor(self):
                return self.query

            def close(self):
                self.closed = True

        connection = Connection()
        with patch('analytics_server.DATABASE_URL', 'postgres://synthetic'), \
                patch('analytics_server.psycopg2.connect', return_value=connection):
            self.assertEqual(analytics_server._demand_gold_rows(1), gold_rows())
        self.assertTrue(connection.closed)
        self.assertEqual(connection.query.calls[0][0],
                         'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        self.assertIn('statement_timeout', connection.query.calls[1][1])
        sql, params = connection.query.calls[2]
        self.assertIn('WHERE product_key=%s', sql)
        self.assertEqual(params, (1,))


if __name__ == '__main__':
    unittest.main()
