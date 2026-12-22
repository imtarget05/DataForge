"""Exercise a separate inference process on a loopback-only ephemeral port."""
import json
import os
import secrets
import subprocess
import sys
from http.client import HTTPConnection
from pathlib import Path

from scripts.export_forecast_release import export_release


def check_release(manifest, payload, expected):
    path = manifest.parent / f"release-{expected['model_version']}.json"
    digest = export_release(manifest, path)
    if os.getenv('DATAFORGE_KIND_DRILL') == '1':
        from scripts.check_forecast_kind import drill
        record = manifest.parent / 'drill-first.json'
        if expected['model_version'] == 1:
            record.write_text(json.dumps([path.read_text(), digest, payload, expected]))
        else:
            raw, first_digest, first_payload, first_expected = json.loads(record.read_text())
            drill([(raw.encode(), first_digest, first_payload, first_expected),
                   (path.read_bytes(), digest, payload, expected)])
    if image := os.getenv('DATAFORGE_TEST_LOCAL_IMAGE'):
        from scripts.check_forecast_container import check_container
        check_container(image, path, digest, payload, expected)
    token = secrets.token_urlsafe(32)
    for invalid in (False, True):
        env = dict(PATH=os.environ['PATH'], PORT='0', MODEL_FILE=str(path),
                   MODEL_VERSION=str(expected['model_version']), MODEL_RUN_ID=expected['run_id'],
                   MODEL_SHA256='0'*64 if invalid else digest, PREDICT_TOKEN=token)
        server = Path(__file__).resolve().parents[1] / 'infra/forecast/server.py'
        proc = subprocess.Popen([sys.executable, '-IB', str(server)], env=env,
                                stdout=subprocess.PIPE, text=True)
        try:
            if invalid and json.loads(proc.stdout.readline())['alert'] != 'forecast_release_rejected':
                raise AssertionError('missing rejection alert')
            port = json.loads(proc.stdout.readline())['port']
            for route, auth, body, status in [
                ('/healthz', False, None, 200), ('/readyz', False, None, 503 if invalid else 200),
                ('/v1/predict', False, payload, 401),
                ('/v1/predict', True, {}, 503 if invalid else 422),
                ('/v1/predict', True, payload, 503 if invalid else 200),
            ]:
                conn = HTTPConnection('127.0.0.1', port, timeout=5)
                conn.request('GET' if body is None else 'POST', route,
                             None if body is None else json.dumps(body),
                             {'Authorization':'Bearer '+token} if auth else {})
                res = conn.getresponse()
                output = json.loads(res.read())
                log = json.loads(proc.stdout.readline())
                conn.close()
                if res.status != status or res.getheader('X-Request-ID') != log['request_id']:
                    raise AssertionError((route, res.status, status))
                if status == 200 and body is not None and (output != expected or log['run_id'] != expected['run_id']):
                    raise AssertionError((output, expected))
        finally:
            proc.terminate()
            proc.wait(timeout=10)
            proc.stdout.close()
    print('PASS isolated inference and rejected digest', expected['model_version'])
