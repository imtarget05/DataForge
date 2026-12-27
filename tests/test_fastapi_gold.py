import sqlite3
import tempfile
import unittest
import json
from pathlib import Path
from unittest.mock import patch
from fastapi.testclient import TestClient
import analytics_api as api
from tests.test_demand_gold_api import gold_rows
from tests.test_demand_inference import valid_manifest


class GoldRoutes(unittest.TestCase):
    def test_fastapi_demand_gold_proxies_auth_scope_prediction_and_audit(self):
        class Model:
            @staticmethod
            def predict(_frame):
                return [12.5]

        client = TestClient(api.app)
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(api.gold, 'TOKEN', 'fixture'), \
                patch.dict(api.os.environ, DATAFORGE_ARTIFACTS_DIR=temporary,
                           DATAFORGE_ANALYTICS_TENANT='alpha',
                           DATAFORGE_MONITORING_DB=temporary + '/audit.db'), \
                patch.object(api.gold, '_demand_gold_rows', return_value=gold_rows()) as query, \
                patch.object(api.gold, '_load_verified_demand_model', return_value=Model()):
            (Path(temporary) / 'demand_model.json').write_text(json.dumps(valid_manifest()))
            path = '/v1/predict/demand/gold'
            self.assertEqual(client.post(path, json={'product_key': 1}).status_code, 401)
            client.headers['Authorization'] = 'Bearer fixture'
            self.assertEqual(client.post(path, json={'product_key': 2}).status_code, 422)
            self.assertEqual(client.post(path, json={'product_key': 1},
                                         headers=[('Authorization', 'Bearer fixture'),
                                                  ('Authorization', 'Bearer fixture')]).status_code, 401)
            self.assertEqual(client.post(path, content=b'x' * 129).status_code, 422)
            query.assert_not_called()
            response = client.post(path, json={'product_key': 1})
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()['data_source'], 'gold')
            self.assertEqual(response.json()['prediction_units'], 12.5)
            self.assertTrue(response.headers['x-request-id'])
            query.assert_called_once_with(1)
            with sqlite3.connect(temporary + '/audit.db') as db:
                rows = db.execute('SELECT route,status FROM analytics_outcomes ORDER BY rowid').fetchall()
            self.assertEqual(rows, [(path, 401), (path, 422), (path, 401),
                                    (path, 422), (path, 200)])

    def test_model_readiness_route_proxies_generic_ready_and_not_ready(self):
        client = TestClient(api.app)
        manifest = {
            'model_name': 'DataForgeDailyRevenue', 'model_version': 4,
            'run_id': 'synthetic-run', 'tracking_uri': 'sqlite:///synthetic.db',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'feature_version': 'daily-revenue-lag-v1',
        }
        with tempfile.TemporaryDirectory() as temporary, \
                patch.dict(api.os.environ, DATAFORGE_ARTIFACTS_DIR=temporary), \
                patch.object(api.gold, '_load_verified_forecast_model') as load_model:
            self.assertEqual(client.get('/readyz/model').status_code, 503)
            manifest_path = Path(temporary) / 'forecast_model.json'
            manifest_path.write_text(json.dumps(manifest))
            self.assertEqual(client.get('/readyz/model').json(), {'status': 'ready'})
            load_model.assert_called_once_with(manifest)
            load_model.side_effect = RuntimeError('synthetic_registry_mismatch')
            unavailable = client.get('/readyz/model')
            self.assertEqual(unavailable.status_code, 503)
            self.assertEqual(unavailable.json(), {'status': 'not_ready'})
            self.assertNotIn('synthetic_registry_mismatch', unavailable.text)

    def test_read_boundary(self):
        client = TestClient(api.app)
        path = '/v1/analytics/revenue'
        with tempfile.TemporaryDirectory() as tmp, patch.object(api.gold, 'TOKEN', 'fixture'), patch.dict(
                api.os.environ, DATAFORGE_ANALYTICS_TENANT='alpha', DATAFORGE_MONITORING_DB=tmp+'/audit.db'), patch.object(
                api.gold, '_query', return_value=([], {}, {})) as query:
            self.assertEqual(client.get(path).status_code, 401)
            client.headers['Authorization'] = 'Bearer fixture'
            for suffix, status in [('tenant=beta', 403), ('dataset=private', 404),
                                   ('tenant=alpha&limit=1&limit=2', 400)]:
                self.assertEqual(client.get(path+'?'+suffix).status_code, status)
            self.assertEqual(client.post('/v1/replays').status_code, 404)
            query.assert_not_called()
            response = client.get(path+'?tenant=alpha&limit=2')
            self.assertEqual(response.status_code, 200)
            self.assertTrue(response.headers['x-request-id'])
            query.assert_called_once_with(None, None, 'USD', 2, None, None)

            with sqlite3.connect(tmp+'/audit.db') as db:
                rows = db.execute('SELECT tenant,status,request_id FROM analytics_outcomes ORDER BY rowid').fetchall()
                self.assertEqual([r[1] for r in rows], [401,403,404,400,200])
                self.assertEqual(rows[-1], ('alpha',200,response.headers['x-request-id']))
            with patch.object(api.gold, '_monitoring_db', side_effect=OSError):
                self.assertEqual(client.get(path).status_code, 503)

    def test_duplicate_authorization_and_tenant_values_fail_closed_before_query(self):
        client = TestClient(api.app)
        path = '/v1/analytics/revenue'
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(api.gold, 'TOKEN', 'fixture'), \
                patch.dict(api.os.environ, DATAFORGE_ANALYTICS_TENANT='alpha',
                           DATAFORGE_MONITORING_DB=tmp+'/audit.db'), \
                patch.object(api.gold, '_query', return_value=([], {}, {})) as query:
            duplicate_auth = client.get(
                path, headers=[('Authorization', 'Bearer fixture'),
                               ('Authorization', 'Bearer fixture')])
            self.assertEqual(duplicate_auth.status_code, 401)
            client.headers['Authorization'] = 'Bearer fixture'
            duplicate_tenant = client.get(path+'?tenant=alpha&tenant=alpha')
            self.assertEqual(duplicate_tenant.status_code, 403)
            query.assert_not_called()

    def test_tenant_filter_fails_closed_when_deployment_tenant_is_unconfigured(self):
        client = TestClient(api.app, headers={'Authorization': 'Bearer fixture'})
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(api.gold, 'TOKEN', 'fixture'), \
                patch.dict(api.os.environ, DATAFORGE_ANALYTICS_TENANT='',
                           DATAFORGE_MONITORING_DB=tmp+'/audit.db'), \
                patch.object(api.gold, '_query', return_value=([], {}, {})) as query:
            response = client.get('/v1/analytics/revenue?tenant=alpha')
        self.assertEqual(response.status_code, 403)
        query.assert_not_called()

    def test_outcome_audit_retains_latest_10000_rows_and_persists_readback(self):
        client = TestClient(api.app)
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(api.gold, 'TOKEN', 'fixture'), \
                patch.dict(api.os.environ, DATAFORGE_ANALYTICS_TENANT='alpha',
                           DATAFORGE_MONITORING_DB=tmp+'/audit.db'), \
                patch.object(api.gold, '_query', return_value=([], {}, {})):
            with sqlite3.connect(tmp+'/audit.db') as db:
                db.execute('''CREATE TABLE analytics_outcomes (
                    request_id TEXT PRIMARY KEY, tenant TEXT NOT NULL,
                    route TEXT NOT NULL, status INTEGER NOT NULL,
                    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)''')
                db.executemany('''INSERT INTO analytics_outcomes
                    (request_id,tenant,route,status) VALUES(?,?,?,?)''',
                    [(f'synthetic-{index:05d}', 'alpha', '/v1/analytics/revenue', 200)
                     for index in range(10001)])
            client.headers['Authorization'] = 'Bearer fixture'
            response = client.get('/v1/analytics/revenue')
            self.assertEqual(response.status_code, 200)
            request_id = response.headers['x-request-id']
            # Read through a fresh connection after the ASGI request transaction.
            with sqlite3.connect(tmp+'/audit.db') as db:
                count = db.execute('SELECT count(*) FROM analytics_outcomes').fetchone()[0]
                oldest = db.execute('''SELECT request_id FROM analytics_outcomes
                                        ORDER BY rowid LIMIT 1''').fetchone()[0]
                self.assertEqual(count, 10000)
                self.assertEqual(oldest, 'synthetic-00002')
                row = db.execute('''SELECT tenant,route,status FROM analytics_outcomes
                                     WHERE request_id=?''', (request_id,)).fetchone()
                self.assertEqual(row, ('alpha', '/v1/analytics/revenue', 200))
