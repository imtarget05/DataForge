"""Read-only inference with no registry, database or administrator credentials."""
import hashlib
import hmac
import json
import math
import os
import re
import uuid
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def load():
    raw = Path(os.environ['MODEL_FILE']).read_bytes()
    if hashlib.sha256(raw).hexdigest() != os.environ['MODEL_SHA256']:
        raise ValueError('digest')
    m = json.loads(raw)
    features = ['day_index', 'day_of_week', 'lag_7', 'weekly_delta']
    model_version = m.get('model_version') if isinstance(m, dict) else None
    if (not isinstance(m, dict) or
            m.get('model_name') != 'DataForgeDailyRevenue' or
            type(model_version) is not int or model_version < 1 or
            str(model_version) != os.environ['MODEL_VERSION'] or
            not isinstance(m.get('run_id'), str) or
            not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', m['run_id']) or
            m['run_id'] != os.environ['MODEL_RUN_ID'] or
            m.get('features') != features or
            m.get('feature_version') != 'daily-revenue-lag-v1' or
            type(m.get('next_day_index')) is not int or m['next_day_index'] < 14 or
            not isinstance(m.get('weights'), list) or len(m['weights']) != len(features) or
            any(type(value) not in (int, float) or not math.isfinite(value)
                for value in [*m['weights'], m.get('intercept')])):
        raise ValueError('contract')
    last_observed = m.get('last_observed_date')
    if not isinstance(last_observed, str):
        raise ValueError('contract')
    try:
        parsed_date = date.fromisoformat(last_observed)
    except ValueError as error:
        raise ValueError('contract') from error
    if parsed_date.isoformat() != last_observed:
        raise ValueError('contract')
    m['target'] = parsed_date + timedelta(days=1)
    return m


class Handler(BaseHTTPRequestHandler):
    timeout = 5

    def log_message(self, *args):
        pass

    def reply(self, status, body):
        rid = uuid.uuid4().hex
        print(json.dumps(dict(request_id=rid, status=status, run_id=model and model['run_id'],
                              version=model and model['model_version'])), flush=True)
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Request-ID', rid)
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == '/healthz':
            return self.reply(200, {'alive': True})
        if self.path == '/readyz':
            return self.reply(200 if model else 503, {'ready': bool(model)})
        self.reply(404, {})

    def do_POST(self):
        if self.path != '/v1/predict':
            return self.reply(404, {})
        authorization = self.headers.get_all('Authorization', [])
        if (len(authorization) != 1 or
                not hmac.compare_digest(authorization[0].encode(), token)):
            return self.reply(401, {})
        if not model:
            return self.reply(503, {})
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= 4096 or self.headers.get('Transfer-Encoding'):
                return self.reply(400, {})
            p = json.loads(self.rfile.read(size))
            day = model['target']
            h = p['history']
            if (set(p) != {'date','history'} or p['date'] != day.isoformat() or
                    not isinstance(h, list) or len(h) != 14 or
                    any(type(v) not in (int,float) or v < 0 or not math.isfinite(v) for v in h)):
                raise ValueError()
            row = [model['next_day_index'], day.weekday(), h[7], h[7]-h[0]]
            cents = round(sum(x*y for x,y in zip(row, model['weights'])) + model['intercept'])
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
            return self.reply(422, {})
        result = {k:model[k] for k in ('model_name','model_version','feature_version','run_id')}
        self.reply(200, dict(result, prediction_cents=cents, target_date=p['date']))


if __name__ == '__main__':
    secret = os.environ['PREDICT_TOKEN'].strip()
    if not secret:
        raise SystemExit('missing token')
    token = ('Bearer ' + secret).encode()
    try:
        model = load()
    except (OSError, KeyError, TypeError, ValueError, OverflowError):
        model = None
        print(json.dumps({'alert':'forecast_release_rejected','expected_version':os.getenv('MODEL_VERSION')}), flush=True)
    server = ThreadingHTTPServer((os.getenv('BIND_HOST','127.0.0.1'), int(os.getenv('PORT','8080'))), Handler)
    print(json.dumps({'port':server.server_port}), flush=True)
    server.serve_forever()
