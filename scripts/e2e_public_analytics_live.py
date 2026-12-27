"""Smoke the read-only analytics process against a local synthetic warehouse."""
from __future__ import annotations

import json
import os
import secrets
import socket
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen


def main() -> int:
    warehouse = os.environ.get('DATAFORGE_DATABASE_URL', '')
    parsed = urlparse(warehouse)
    if parsed.hostname != '127.0.0.1' or parsed.path != '/dataforge_warehouse':
        raise SystemExit('Use the loopback synthetic dataforge_warehouse database')
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    token = secrets.token_urlsafe(32)
    environment = {**os.environ, 'DATAFORGE_ANALYTICS_TOKEN': token,
                   'DATAFORGE_BIND_HOST': '127.0.0.1', 'DATAFORGE_PORT': str(port)}
    process = subprocess.Popen([sys.executable, 'public_analytics_server.py'],
                               env=environment, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL)

    def request(path: str, method: str = 'GET', authorized: bool = True) -> tuple[int, dict | None]:
        headers = {'Authorization': 'Bearer ' + token} if authorized else {}
        req = Request(f'http://127.0.0.1:{port}{path}', method=method, headers=headers)
        try:
            with urlopen(req, timeout=10) as response:
                return response.status, json.loads(response.read()) if path != '/' else None
        except HTTPError as error:
            return error.code, None

    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError('public_analytics_process_exited')
            try:
                if request('/health')[0] == 200:
                    break
            except URLError:
                time.sleep(.1)
        else:
            raise RuntimeError('public_analytics_start_timeout')
        public_paths = (
            '/', '/health', '/readyz', '/v1/analytics/revenue?currency_code=USD',
            '/v1/analytics/quality', '/v1/analytics/portfolio-marts',
        )
        statuses = {path: request(path)[0] for path in public_paths}
        statuses['unauthorized_revenue'] = request('/v1/analytics/revenue', authorized=False)[0]
        statuses['private_replay'] = request('/v1/replays', method='POST')[0]
        statuses['private_model'] = request('/v1/models/drift')[0]
        passed = (all(statuses[path] == 200 for path in public_paths)
                  and statuses['unauthorized_revenue'] == 401
                  and statuses['private_replay'] == 404
                  and statuses['private_model'] == 404)
        print(json.dumps({'result': 'PASS' if passed else 'FAIL', 'statuses': statuses},
                         sort_keys=True))
        return 0 if passed else 1
    finally:
        process.terminate()
        process.wait(timeout=10)


if __name__ == '__main__':
    raise SystemExit(main())
