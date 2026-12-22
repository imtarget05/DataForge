"""Manual Actions drill. No implicit kube context, ingress, cloud or external registry."""
import json
import os
import secrets
import subprocess
import time
from http.client import HTTPConnection
from pathlib import Path

import yaml
from infra.forecast.render import render


def kubectl(*args):
    config = Path(os.environ['RUNNER_TEMP']) / 'forecast-kubeconfig'
    if os.environ.get('GITHUB_ACTIONS') != 'true' or os.environ.get('KUBECONFIG') != str(config):
        raise RuntimeError('Disposable runner kubeconfig required')
    cluster = yaml.safe_load(config.read_text())['clusters']
    if len(cluster) != 1 or not cluster[0]['cluster']['server'].startswith('https://127.0.0.1:'):
        raise RuntimeError('Expected one loopback cluster')
    return ['kubectl', '--kubeconfig', str(config), '--context', 'kind-dataforge-demo',
            '-n', 'dataforge', *args]


def run(*args, stdin=None):
    proc = subprocess.run(kubectl(*args), input=stdin, text=True, capture_output=True, timeout=175)
    if proc.returncode:
        raise RuntimeError('kubectl failed' if stdin else proc.stderr + proc.stdout)
    return proc.stdout


def get(*args):
    return json.loads(run('get', *args, '-o', 'json'))


def wait_for(check, seconds=80):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        result = check()
        if result:
            return result
        time.sleep(2)
    raise TimeoutError(check.__name__)


def verify(token, payload, expected):
    deployment = get('deployment/forecast')
    spec = deployment['spec']['template']['spec']['containers'][0]
    assert spec['readinessProbe']['httpGet']['path'] == '/readyz'
    assert spec['livenessProbe']['httpGet']['path'] == '/healthz'
    assert all(spec['resources'][key][field] for key in ('limits', 'requests')
               for field in ('cpu', 'memory'))
    assert get('service/forecast')['spec']['type'] == 'ClusterIP'
    endpoints = get('endpointslices', '-l', 'kubernetes.io/service-name=forecast')['items']
    ready = {ep['targetRef']['name'] for item in endpoints for ep in item['endpoints']
             if ep['conditions']['ready']}
    assert len(ready) == 2, ready
    proc = subprocess.Popen(kubectl('port-forward', '--address=127.0.0.1', 'service/forecast', ':8080'),
                            text=True, stdout=subprocess.PIPE)
    try:
        port = int(proc.stdout.readline().split(' -> ')[0].split(':')[-1])
        for path, body, auth, status in [('/healthz', None, False, 200), ('/readyz', None, False, 200),
                                        ('/v1/predict', payload, False, 401),
                                        ('/v1/predict', payload, True, 200)]:
            conn = HTTPConnection('127.0.0.1', port, timeout=5)
            conn.request('GET' if body is None else 'POST', path, json.dumps(body) if body else None,
                         {'Authorization': 'Bearer ' + token} if auth else {})
            response = conn.getresponse()
            result = json.loads(response.read())
            conn.close()
            assert response.status == status, (path, response.status)
        assert result == expected
        rid = response.getheader('X-Request-ID')
        assert rid
        logs = [json.loads(line) for pod in ready for line in run('logs', pod).splitlines()]
        assert any(row.get('request_id') == rid and row['run_id'] == expected['run_id']
                   and row['version'] == expected['model_version'] for row in logs)
        print('PASS serving', expected['model_version'], expected['run_id'], rid, spec['resources'])
    finally:
        proc.terminate()
        proc.wait(timeout=10)
    return deployment['metadata']['annotations']['deployment.kubernetes.io/revision']


def drill(releases):
    token = secrets.token_urlsafe(32)
    run('create', 'namespace', 'dataforge')
    run('create', '-f', '-', stdin=json.dumps(dict(apiVersion='v1', kind='Secret',
        metadata=dict(name='forecast-auth'), stringData=dict(token=token))))
    revisions = []
    image = 'dataforge-forecast:' + os.environ['GITHUB_SHA']
    for raw, digest, payload, expected in releases:
        run('apply', '-f', '-', stdin=render(raw, digest, image))
        run('rollout', 'status', 'deployment/forecast', '--timeout=150s')
        revisions.append(verify(token, payload, expected))
    assert len(set(revisions)) == 2
    run('set', 'env', 'deployment/forecast', 'MODEL_SHA256=' + '0'*64)

    def rejection():
        for pod in get('pods', '-l', 'app=forecast')['items']:
            env = pod['spec']['containers'][0]['env']
            if not any(v['name'] == 'MODEL_SHA256' for v in env):
                continue
            statuses = pod['status'].get('containerStatuses', [])
            if not statuses or 'running' not in statuses[0]['state']:
                continue
            assert not statuses[0]['ready']
            logs = run('logs', pod['metadata']['name'])
            if 'forecast_release_rejected' in logs and '"status": 503' in logs:
                return pod['metadata']['name']
    name = wait_for(rejection)
    print('::warning title=forecast_release_rejected::Invalid digest blocked on ' + name)
    verify(token, payload, expected)
    run('rollout', 'undo', 'deployment/forecast', '--to-revision=' + revisions[0])
    run('rollout', 'status', 'deployment/forecast', '--timeout=150s')
    verify(token, releases[0][2], releases[0][3])
    print('PASS blocked invalid rollout and restored revision', revisions[0])
