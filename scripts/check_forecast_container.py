"""Run the exported MLflow release inside the local Docker Desktop image."""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import time
from http.client import HTTPConnection

import yaml

from infra.forecast.render import render


def docker(*args, env=None):
    return subprocess.check_output(['docker', *args], env=env, text=True, timeout=45).strip()


def check_container(image, path, digest, payload, expected):
    if docker('context', 'show') != 'desktop-linux' or os.getenv('DOCKER_HOST'):
        raise RuntimeError('isolated Docker Desktop context required')
    raw = path.read_bytes()
    config, identity, deployment, _ = yaml.safe_load_all(render(raw, digest, image))
    pod = deployment['spec']['template']['spec']
    container = pod['containers'][0]
    if container['resources']['limits'] != {'cpu':'250m','memory':'96Mi'}:
        raise AssertionError('review changed resource limits')
    with tempfile.TemporaryDirectory() as tmp:
        bundle = Path(tmp) / 'model.json'
        bundle.write_text(config['data']['model.json'])
        bundle.chmod(0o444)
        for bad in (False, True):
            token = secrets.token_urlsafe(32)
            env = dict(os.environ, **identity['data'], PREDICT_TOKEN=token)
            if bad:
                env['MODEL_SHA256'] = '0' * 64
            cid = docker('run', '--pull=never', '-d', '--read-only', '--cap-drop=ALL',
                         '--security-opt=no-new-privileges', '--cpus=.25', '--memory=96m',
                         '--memory-swap=96m', '--pids-limit=32', '-p', '127.0.0.1::8080',
                         '--mount', f'type=bind,src={bundle},dst=/release/model.json,readonly',
                         '-e','MODEL_FILE=/release/model.json','-e','BIND_HOST=0.0.0.0',
                         '-e','PREDICT_TOKEN','-e','MODEL_VERSION','-e','MODEL_RUN_ID',
                         '-e','MODEL_SHA256', image, env=env)
            if not re.fullmatch('[a-f0-9]{64}',cid):
                raise RuntimeError('invalid container id')
            try:
                address = docker('port', cid, '8080/tcp')
                if not address.startswith('127.0.0.1:'):
                    raise AssertionError('unexpected bind')
                port = int(address.split(':')[1])
                for _ in range(50):
                    try:
                        conn = HTTPConnection('127.0.0.1',port,timeout=2)
                        conn.request('GET','/healthz')
                        if conn.getresponse().status == 200:
                            break
                    except OSError:
                        time.sleep(.1)
                    finally:
                        conn.close()
                else:
                    raise RuntimeError('container startup timeout')
                if docker('exec',cid,'id','-u') != '10001':
                    raise AssertionError('unexpected process uid')
                ids = {}
                for route, body, auth, required in [
                    ('/readyz',None,False,503 if bad else 200),
                    ('/v1/predict',payload,False,401),
                    ('/v1/models/DataForgeDailyRevenue/promote',{},True,404),
                    ('/v1/predict',{},True,503 if bad else 422),
                    ('/v1/predict',payload,True,503 if bad else 200),
                ]:
                    conn = HTTPConnection('127.0.0.1',port,timeout=5)
                    try:
                        conn.request('GET' if body is None else 'POST',route,
                                     None if body is None else json.dumps(body),
                                     {'Authorization':'Bearer '+token} if auth else {})
                        response = conn.getresponse()
                        output = json.loads(response.read())
                        rid = response.getheader('X-Request-ID')
                        if response.status != required or not rid or rid in ids:
                            raise AssertionError((route, response.status, required))
                        ids[rid] = required
                        if required == 200 and body is not None and output != expected:
                            raise AssertionError('container prediction differs from registry')
                    finally:
                        conn.close()
                logs = docker('logs',cid)
                if token in logs or 'history' in logs:
                    raise AssertionError('sensitive log')
                events = [json.loads(row) for row in logs.splitlines()]
                records = {row['request_id']:row for row in events if 'request_id' in row}
                if any(records[key]['status'] != val or
                       records[key]['run_id'] != (None if bad else expected['run_id'])
                       for key,val in ids.items()):
                    raise AssertionError('request trace mismatch')
                if any(row.get('alert') == 'forecast_release_rejected' for row in events) != bad:
                    raise AssertionError('alert mismatch')
                print('PASS constrained container',expected['model_version'],'rejected' if bad else 'ready')
            finally:
                docker('rm','-f',cid)
