"""Train a synthetic temporal fraud candidate and serve it through the authenticated WSGI route."""
from __future__ import annotations

import json
import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from wsgiref.simple_server import make_server, WSGIServer
from socketserver import ThreadingMixIn

ROOT = Path(__file__).resolve().parents[1]
TOKEN = 'dataforge-fraud-model-e2e-token'
os.environ['DATAFORGE_ANALYTICS_TOKEN'] = TOKEN
sys.path.insert(0, str(ROOT))
from train_fraud_model import main as train  # noqa: E402
from analytics_server import _aggregate_booking_feature_rows, application  # noqa: E402


class ThreadingWSGIServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True


def post(base: str, token: str | None, payload: dict) -> tuple[int, dict]:
    headers = {'Content-Type': 'application/json'}
    if token:
        headers['Authorization'] = f'Bearer {token}'
    request = Request(base + '/v1/risk/score', data=json.dumps(payload).encode(), headers=headers)
    try:
        with urlopen(request, timeout=60) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def main() -> int:
    if not os.getenv('DATAFORGE_DATABASE_URL'):
        raise SystemExit('Set DATAFORGE_DATABASE_URL to the warehouse database for history-backed scoring')
    with tempfile.TemporaryDirectory(prefix='dataforge-fraud-e2e-') as directory:
        manifest = train(artifacts_dir=Path(directory))
        os.environ['DATAFORGE_FRAUD_MODEL_MANIFEST'] = str(Path(directory) / 'fraud_model.json')
        with make_server('127.0.0.1', 0, application, server_class=ThreadingWSGIServer) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f'http://127.0.0.1:{server.server_port}'
                database_url = os.environ['DATAFORGE_DATABASE_URL']
                import psycopg2
                with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
                    cursor.execute('''SELECT completed_at FROM booking_feature_history_migrations
                                       WHERE migration_name='backfill_current_canonical_v1' ''')
                    history_started_at = cursor.fetchone()[0]
                feature_cutoff = max(
                    datetime.now(timezone.utc).replace(microsecond=0) - timedelta(days=2),
                    history_started_at + timedelta(minutes=1))
                payload = {'amount_cents': 260_000, 'currency_code': 'USD',
                           'event_time': feature_cutoff.isoformat(),
                           'booking_id': 'synthetic-1', 'event_id': 'event-1'}
                history = [
                    {'event_id': 'e2e-fraud-0', 'event_type': 'paid', 'amount_cents': 80_000,
                     'currency_code': 'USD', 'event_time': feature_cutoff - timedelta(days=4),
                     'visible_at': feature_cutoff - timedelta(seconds=1), 'is_deleted': False},
                    {'event_id': 'e2e-fraud-1', 'event_type': 'cancelled', 'amount_cents': 0,
                     'currency_code': 'USD', 'event_time': feature_cutoff - timedelta(days=2),
                     'visible_at': feature_cutoff - timedelta(seconds=1), 'is_deleted': False},
                    {'event_id': 'e2e-fraud-2', 'event_type': 'paid', 'amount_cents': 40_000,
                     'currency_code': 'USD', 'event_time': feature_cutoff + timedelta(days=1),
                     'visible_at': feature_cutoff + timedelta(days=1), 'is_deleted': True},
                ]
                if database_url:
                    with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
                        cursor.executemany('''INSERT INTO canonical_booking_events
                            (event_id,booking_id,event_type,amount_cents,currency_code,event_time,is_deleted,source_partition,source_offset)
                            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)''', [
                            (row['event_id'], payload['booking_id'], row['event_type'], row['amount_cents'],
                             row['currency_code'], row['event_time'], row['is_deleted'], 900001, index)
                            for index, row in enumerate(history)])
                        cursor.executemany('''INSERT INTO canonical_booking_event_versions
                            (topic,partition_id,kafka_offset,event_id,booking_id,event_type,amount_cents,
                             currency_code,event_time,is_deleted,visible_at)
                            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''', [
                            ('synthetic.fraud.e2e', 900001, index, row['event_id'], payload['booking_id'],
                             row['event_type'], row['amount_cents'], row['currency_code'], row['event_time'],
                             row['is_deleted'], row['visible_at'])
                            for index, row in enumerate(history)])
                denied, _ = post(base, None, payload)
                served, prediction = post(base, TOKEN, payload)
                malformed, _ = post(base, TOKEN, {**payload, 'currency_code': 'NOPE'})
            finally:
                server.shutdown()
                thread.join(timeout=5)
        if database_url:
            with psycopg2.connect(database_url) as connection, connection.cursor() as cursor:
                cursor.execute("DELETE FROM canonical_booking_events WHERE event_id LIKE 'e2e-fraud-%'")
                cursor.execute("DELETE FROM canonical_booking_event_versions WHERE topic='synthetic.fraud.e2e'")
        decision_time = datetime.fromisoformat(prediction['feature_snapshot']['snapshot_as_of'])
        expected_rows = history + [{
            'event_type': 'paid', 'amount_cents': payload['amount_cents'],
            'currency_code': payload['currency_code'], 'event_time': datetime.fromisoformat(payload['event_time']),
            'is_deleted': False,
        }]
        online_features = _aggregate_booking_feature_rows(payload['booking_id'], expected_rows, decision_time)['features']
        import mlflow
        import mlflow.sklearn
        import pandas as pd
        mlflow.set_tracking_uri(manifest['tracking_uri'])
        model = mlflow.sklearn.load_model(manifest['model_uri'])
        parity_probability = float(model.predict_proba(pd.DataFrame([online_features], columns=manifest['features']))[0][1])
        feature_parity = abs(parity_probability - prediction.get('risk_probability', -1)) < 1e-6
        passed = (denied == 401 and served == 200 and malformed == 422 and feature_parity and
                  prediction['feature_snapshot']['paid_event_count'] == 2 and
                  prediction['feature_snapshot']['cancelled_event_count'] == 1 and
                  prediction.get('model_version') == f"{manifest['model_name']}:{manifest['model_version']}" and
                  prediction.get('feature_version') == 'booking-history-v1' and
                  prediction.get('training_labels_available') is True and prediction.get('label_source') == 'synthetic' and
                  prediction.get('automated_block') is False and
                  prediction.get('evaluation') == manifest['holdout_metrics'])
        print(json.dumps({'result': 'PASS' if passed else 'FAIL', 'unauthorized_status': denied,
                          'served_status': served, 'invalid_status': malformed,
                          'model_version': prediction.get('model_version'),
                          'training_serving_probability_parity': feature_parity,
                          'canonical_history_rows': len(history),
                          'history_tombstone_excluded': prediction['feature_snapshot']['paid_event_count'] == 2,
                          'serving_probability': prediction.get('risk_probability'),
                          'offline_probability': round(parity_probability, 6),
                          'holdout_metrics': manifest['holdout_metrics'],
                          'synthetic_label_scope': prediction.get('label_source'),
                          'automated_block': prediction.get('automated_block')}))
        return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
