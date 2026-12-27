"""Read-only FastAPI surface for one isolated Gold warehouse per tenant."""
import os
import sqlite3
from io import BytesIO
from contextlib import closing
from urllib.parse import urlencode
import uuid
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from fastapi.security import HTTPBearer
from fastapi import Depends
import analytics_server as gold

app = FastAPI(title="DataForge Gold", docs_url=None, redoc_url=None, openapi_url=None)
bearer = HTTPBearer(auto_error=False)


def dispatch(request: Request, request_id: str, body: bytes | None = None):
    """Reuse the dashboard and Gold handler, including strict duplicate checks."""
    headers = {}
    status = []

    def start(line, pairs):
        status.append(int(line.split()[0]))
        headers.update(pairs)

    auth = request.headers.getlist("authorization")
    environ = dict(PATH_INFO=request.scope["path"], REQUEST_METHOD=request.method,
                   HTTP_AUTHORIZATION=auth[0] if len(auth) == 1 else "",
                   HTTP_X_REQUEST_ID=request_id)
    if body is not None:
        environ["CONTENT_LENGTH"] = str(len(body))
        environ["wsgi.input"] = BytesIO(body)
    if "tenant" in request.query_params:
        tenants = request.query_params.getlist("tenant")
        tenant = os.getenv("DATAFORGE_ANALYTICS_TENANT")
        if not tenant or tenants != [tenant] or not gold._authorized(environ):
            return JSONResponse({"error": "forbidden"}, 403,
                                headers={"X-Request-ID": request_id})
    environ["QUERY_STRING"] = urlencode([(k, v) for k, v in request.query_params.multi_items() if k != "tenant"]) if "tenant" in request.query_params else request.url.query
    body = b"".join(gold.application(environ, start))
    return Response(body, status[0], headers)


@app.get("/")
@app.get("/healthz")
@app.get("/readyz")
def dashboard(request: Request):
    return dispatch(request, str(uuid.uuid4()))


@app.get("/readyz/model")
def model_readiness(request: Request):
    """Expose the WSGI model-registry readiness result through the FastAPI service."""
    return dispatch(request, str(uuid.uuid4()))


def audited_dispatch(request: Request, request_id: str, body: bytes | None = None):
    response = dispatch(request, request_id, body)
    try:
        with closing(sqlite3.connect(gold._monitoring_db(), timeout=2)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS analytics_outcomes (
                request_id TEXT PRIMARY KEY, tenant TEXT NOT NULL,
                route TEXT NOT NULL, status INTEGER NOT NULL,
                recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)""")
            db.execute("""INSERT INTO analytics_outcomes
                          (request_id, tenant, route, status) VALUES (?, ?, ?, ?)""",
                       (request_id, os.getenv("DATAFORGE_ANALYTICS_TENANT") or "local",
                        request.scope["path"], response.status_code))
            db.execute("""DELETE FROM analytics_outcomes WHERE rowid <=
                          (SELECT rowid FROM analytics_outcomes ORDER BY rowid DESC
                           LIMIT 1 OFFSET 10000)""")
    except (OSError, sqlite3.Error):
        return JSONResponse({"error": "audit_unavailable"}, 503,
                            headers={"X-Request-ID": request_id})
    return response


@app.get("/v1/analytics/quality", dependencies=[Depends(bearer)])
@app.get("/v1/analytics/freshness", dependencies=[Depends(bearer)])
@app.get("/v1/analytics/revenue", dependencies=[Depends(bearer)])
def analytics(request: Request):
    request_id = str(uuid.uuid4())
    return audited_dispatch(request, request_id)


@app.post("/v1/predict/demand/gold", dependencies=[Depends(bearer)])
async def demand_gold(request: Request):
    request_id = str(uuid.uuid4())
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 128:
            return audited_dispatch(request, request_id, b'x' * 129)
        body.extend(chunk)
    return audited_dispatch(request, request_id, bytes(body))
