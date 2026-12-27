"""Read-only public entry point for the authenticated Gold dashboard.

Mage, CDC, model serving, replay and promotion endpoints stay on the private
application entry point. Route filtering happens before those handlers run.
"""
from __future__ import annotations

import os
from wsgiref.simple_server import make_server

from analytics_server import application as analytics_application

PUBLIC_GET_PATHS = frozenset({
    '/', '/health', '/healthz', '/readyz',
    '/v1/analytics/revenue', '/v1/analytics/quality',
    '/v1/analytics/portfolio-marts', '/v1/analytics/freshness',
})


def application(environ, start_response):
    if environ.get('REQUEST_METHOD') != 'GET' or environ.get('PATH_INFO') not in PUBLIC_GET_PATHS:
        body = b'{"error":"not_found"}'
        start_response('404 Not Found', [('Content-Type', 'application/json'),
                                         ('Content-Length', str(len(body))),
                                         ('Cache-Control', 'no-store')])
        return [body]
    return analytics_application(environ, start_response)


if __name__ == '__main__':
    if not os.environ.get('DATAFORGE_ANALYTICS_TOKEN') or not os.environ.get('DATAFORGE_DATABASE_URL'):
        raise SystemExit('Set DATAFORGE_ANALYTICS_TOKEN and DATAFORGE_DATABASE_URL')
    host = os.environ.get('DATAFORGE_BIND_HOST', '127.0.0.1')
    port = int(os.environ.get('DATAFORGE_PORT', '6790'))
    with make_server(host, port, application) as server:
        print(f'DataForge read-only analytics listening on http://{host}:{port}')
        server.serve_forever()
