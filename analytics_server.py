"""Small, authenticated read-only API and dashboard for the Gold revenue mart."""
from __future__ import annotations

import base64
import csv
import fcntl
import hashlib
import hmac
import json
import math
import os
import re
import sqlite3
import subprocess
import threading
import unicodedata
import uuid
from contextlib import closing, contextmanager
from datetime import UTC, date, datetime, timedelta, timezone
from numbers import Integral
from pathlib import Path
from urllib.parse import parse_qs
from wsgiref.simple_server import make_server

import psycopg2
from psycopg2.extras import RealDictCursor

TOKEN = os.environ.get("DATAFORGE_ANALYTICS_TOKEN", "")
DATABASE_URL = os.environ.get("DATAFORGE_DATABASE_URL", "")
STALE_AFTER_HOURS = int(os.environ.get("DATAFORGE_STALE_AFTER_HOURS", "24"))
_MODEL_ROLLBACK_LOCK = threading.RLock()
_FORECAST_MODEL_CACHE: tuple[tuple[str, str, str, str, str], object] | None = None
_DEMAND_MODEL_CACHE: tuple[tuple[str, str, str, str, str], object] | None = None


@contextmanager
def _model_rollback_lock(manifest_path: Path):
    """Serialize rollbacks across threads and processes sharing local artifacts."""
    # Share the promotion lock so approval and rollback cannot race on this host.
    lock_path = manifest_path.with_name('.promotion.lock')
    with _MODEL_ROLLBACK_LOCK, lock_path.open('a') as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

_RUNTIME_COLUMN_LOCK = threading.Lock()
_RUNTIME_COLUMN_LINEAGE: dict[str, list[dict]] = {}
_MAX_RUNTIME_LINEAGE_DATASETS = 64
_MAX_RUNTIME_LINEAGE_OBSERVATIONS_PER_DATASET = 128
MAX_REPLAY_WINDOW_CALENDAR_DAYS = 366


def _record_runtime_column_access(dataset_id: str, table: str, column: str) -> None:
    _record_runtime_column_accesses(dataset_id, [(column, table, column)])


def _record_runtime_column_accesses(dataset_id: str, observations: list[tuple[str, ...]]) -> None:
    """Persist successful query column metadata without retaining SQL text."""
    if not observations:
        return
    normalized = []
    for observation in observations:
        if len(observation) == 2:
            table, source_column = observation
            output_column = source_column
        elif len(observation) == 3:
            output_column, table, source_column = observation
        else:
            continue
        if all(isinstance(value, str) and value for value in
               (output_column, table, source_column)):
            normalized.append((output_column, table, source_column))
    if not normalized:
        return
    recorded_at = datetime.now(timezone.utc).isoformat()
    with _RUNTIME_COLUMN_LOCK:
        if dataset_id not in _RUNTIME_COLUMN_LINEAGE:
            if len(_RUNTIME_COLUMN_LINEAGE) >= _MAX_RUNTIME_LINEAGE_DATASETS:
                _RUNTIME_COLUMN_LINEAGE.pop(next(iter(_RUNTIME_COLUMN_LINEAGE)))
            _RUNTIME_COLUMN_LINEAGE[dataset_id] = []
        records = _RUNTIME_COLUMN_LINEAGE[dataset_id]
        records.extend({'table': table, 'column': output_column,
                        'source_column': source_column, 'recorded_at': recorded_at}
                       for output_column, table, source_column in normalized)
        if len(records) > _MAX_RUNTIME_LINEAGE_OBSERVATIONS_PER_DATASET:
            del records[:-_MAX_RUNTIME_LINEAGE_OBSERVATIONS_PER_DATASET]
    try:
        with sqlite3.connect(_monitoring_db(), timeout=2) as db:
            db.execute('''CREATE TABLE IF NOT EXISTS runtime_column_accesses(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dataset_id TEXT NOT NULL,
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                output_column_name TEXT,
                recorded_at TEXT NOT NULL)''')
            schema = {row[1] for row in db.execute(
                'PRAGMA table_info(runtime_column_accesses)').fetchall()}
            if 'output_column_name' not in schema:
                db.execute('ALTER TABLE runtime_column_accesses ADD COLUMN output_column_name TEXT')
            db.execute('''CREATE INDEX IF NOT EXISTS runtime_column_accesses_dataset_id
                          ON runtime_column_accesses(dataset_id,id)''')
            db.executemany('''INSERT INTO runtime_column_accesses
                              (dataset_id,table_name,column_name,output_column_name,recorded_at)
                              VALUES(?,?,?,?,?)''',
                           [(dataset_id, table, source_column, output_column, recorded_at)
                            for output_column, table, source_column in normalized])
            db.execute('''DELETE FROM runtime_column_accesses
                          WHERE dataset_id=? AND id NOT IN (
                            SELECT id FROM runtime_column_accesses WHERE dataset_id=?
                            ORDER BY id DESC LIMIT ?)''',
                       (dataset_id, dataset_id, _MAX_RUNTIME_LINEAGE_OBSERVATIONS_PER_DATASET))
            db.execute('''DELETE FROM runtime_column_accesses WHERE dataset_id NOT IN (
                            SELECT dataset_id FROM runtime_column_accesses
                            GROUP BY dataset_id ORDER BY MAX(id) DESC LIMIT ?)''',
                       (_MAX_RUNTIME_LINEAGE_DATASETS,))
    except (sqlite3.Error, OSError):
        # Lineage collection must not turn an otherwise successful analytics
        # query into a failed request; the bounded process-local cache remains.
        return


def _runtime_column_lineage_for(dataset_id: str, sensitive_columns=frozenset()) -> list[dict]:
    """Return persisted runtime column accesses, with a process-local fallback."""
    with _RUNTIME_COLUMN_LOCK:
        records = list(_RUNTIME_COLUMN_LINEAGE.get(dataset_id, []))
    try:
        database_path = _monitoring_db()
        if database_path.is_file():
            with sqlite3.connect(database_path, timeout=2) as db:
                rows = db.execute('''SELECT table_name,column_name,recorded_at,
                                            COALESCE(output_column_name,column_name)
                                       FROM runtime_column_accesses WHERE dataset_id=?
                                       ORDER BY id DESC LIMIT ?''',
                                  (dataset_id, _MAX_RUNTIME_LINEAGE_OBSERVATIONS_PER_DATASET)).fetchall()
            records.extend({'table': table, 'source_column': source_column,
                            'column': output_column, 'recorded_at': recorded_at}
                           for table, source_column, recorded_at, output_column in rows)
    except (sqlite3.Error, OSError):
        pass
    merged: dict[str, list[dict]] = {}
    seen_dependencies: dict[str, set[tuple[str, str]]] = {}
    for record in records:
        source_column = record.get('source_column', record['column'])
        if (record['column'].lower() in sensitive_columns or
                source_column.lower() in sensitive_columns or
                _lineage_column_is_sensitive(record['column'], {}) or
                _lineage_column_is_sensitive(source_column, {})):
            continue
        dependency = (record['table'], source_column)
        seen = seen_dependencies.setdefault(record['column'], set())
        if dependency in seen:
            continue
        seen.add(dependency)
        merged.setdefault(record['column'], []).append({
            'dataset_id': record['table'], 'column': source_column,
        })
    merged = {
        column: [dependency for dependency in dependencies
                 if dependency['column'].lower() not in sensitive_columns and
                 not _lineage_column_is_sensitive(dependency['column'], {})]
        for column, dependencies in merged.items()
    }
    merged = {column: dependencies for column, dependencies in merged.items() if dependencies}
    return [{'column': name, 'depends_on': deps} for name, deps in merged.items()]


def _merge_runtime_column_lineage(dataset_id: str, column_lineage: list[dict],
                                  sensitive_columns=frozenset()) -> tuple[list[dict], bool, str]:
    """Merge observed runtime column accesses with static lineage; fall back to static when none."""
    runtime = _runtime_column_lineage_for(dataset_id, sensitive_columns)
    if not runtime:
        return column_lineage, False, ('compiled_sql_expression_dependencies' if column_lineage else 'unavailable')
    merged = {entry['column']: list(entry['depends_on']) for entry in column_lineage}
    for entry in runtime:
        column = entry['column']
        merged.setdefault(column, [])
        for dep in entry['depends_on']:
            if dep not in merged[column]:
                merged[column].append(dep)
    column_lineage = [{'column': name, 'depends_on': deps} for name, deps in merged.items()]
    return column_lineage, True, 'runtime_column_access_observations'


def _execute_with_column_lineage(cursor, sql: str, params=(), dataset_id: str | None = None):
    """Execute SQL and record parsed column metadata only after successful execution."""
    observed = []
    try:
        from sqlglot import exp, parse_one
        from sqlglot.optimizer.scope import Scope, build_scope
        tree = parse_one(sql, read='postgres')
        target = dataset_id
        root_scope = build_scope(tree)

        def identifier_name(identifier):
            if isinstance(identifier, exp.Identifier):
                return identifier.name if identifier.args.get('quoted') else identifier.name.lower()
            if isinstance(identifier, str):
                return identifier.lower()
            return ''

        def physical_name(table):
            return '.'.join(name for name in
                            (identifier_name(table.args.get('catalog')),
                             identifier_name(table.args.get('db')),
                             identifier_name(table.this)) if name)

        def projection_name(projection):
            alias = projection.args.get('alias')
            if isinstance(alias, exp.Identifier):
                return identifier_name(alias)
            if isinstance(projection, exp.Column):
                return identifier_name(projection.this)
            name = projection.alias_or_name
            return name.lower() if isinstance(name, str) else ''

        def resolve_output(scope: Scope, output_name: str, visited: frozenset):
            key = (id(scope), output_name)
            if key in visited:
                return []
            next_visited = visited | {key}
            results = []
            projection_scopes = ([scope] if isinstance(scope.expression, exp.Select)
                                 else scope.set_operation_scopes
                                 if isinstance(scope.expression, exp.SetOperation) else [])
            for projection_scope in projection_scopes:
                for projection in projection_scope.expression.selects:
                    if projection_name(projection) != output_name:
                        continue
                    for column in projection.find_all(exp.Column):
                        if column.find_ancestor(exp.Select) is projection_scope.expression:
                            results.extend(resolve_column(projection_scope, column, next_visited))
            return results

        def resolve_column(scope: Scope, column, visited=frozenset()):
            qualifier = identifier_name(column.args.get('table'))
            if qualifier:
                source = scope.sources.get(qualifier)
            elif len(scope.sources) == 1:
                source = next(iter(scope.sources.values()))
            else:
                # An unqualified reference across multiple sources cannot be
                # attributed safely without schema resolution.
                return []
            if isinstance(source, Scope):
                return resolve_output(source, identifier_name(column.this), visited)
            if isinstance(source, exp.Table):
                name = physical_name(source)
                column_name = identifier_name(column.this)
                return [(name, column_name)] if name and column_name else []
            return []

        parsed_observations = []
        if root_scope is not None:
            scopes = ([root_scope] if isinstance(root_scope.expression, exp.Select)
                      else root_scope.set_operation_scopes)
            for scope in scopes:
                for projection in scope.expression.selects:
                    output_column = projection_name(projection)
                    if not output_column:
                        continue
                    dependencies = []
                    for column in projection.find_all(exp.Column):
                        if column.find_ancestor(exp.Select) is scope.expression:
                            dependencies.extend(resolve_column(scope, column))
                    parsed_observations.extend(
                        (target or table, output_column, table, source_column)
                        for table, source_column in dependencies)
        observed = parsed_observations
    except Exception:
        # Do not persist a partial parse if scope construction or traversal
        # failed. Query execution remains independent of lineage availability.
        pass
    result = cursor.execute(sql, params)
    by_dataset: dict[str, list[tuple[str, str, str]]] = {}
    for target, output_column, table, source_column in observed:
        by_dataset.setdefault(target, []).append((output_column, table, source_column))
    for target, accesses in by_dataset.items():
        _record_runtime_column_accesses(target, accesses)
    return result



def _authorized(environ: dict) -> bool:
    supplied = environ.get("HTTP_AUTHORIZATION", "")
    expected = f"Bearer {TOKEN}"
    return bool(TOKEN) and hmac.compare_digest(supplied, expected)


def _lineage_authorized(environ: dict) -> bool:
    """Use a governance-scoped bearer when configured; otherwise retain local compatibility."""
    token = os.environ.get('DATAFORGE_LINEAGE_TOKEN', '') or TOKEN
    supplied = environ.get('HTTP_AUTHORIZATION', '')
    return bool(token) and hmac.compare_digest(supplied, f'Bearer {token}')


def _model_admin_authorized(environ: dict) -> bool:
    token = os.getenv('DATAFORGE_MODEL_ADMIN_TOKEN', '')
    supplied = environ.get('HTTP_AUTHORIZATION', '')
    return (bool(token) and
            (not TOKEN or not hmac.compare_digest(token, TOKEN)) and
            hmac.compare_digest(supplied, f'Bearer {token}'))


def _model_reviewer_identity(environ: dict, configured: str) -> str | None:
    """Resolve a reviewer from server-side token mapping; reject bad config closed."""
    try:
        reviewers = json.loads(configured)
    except (TypeError, ValueError):
        return None
    if not isinstance(reviewers, dict) or not reviewers or len(reviewers) > 50:
        return None
    tokens = list(reviewers.values())
    if (any(not isinstance(identity, str) or not identity.strip() or
            identity != identity.strip() or len(identity) > 120 or
            any(unicodedata.category(char) == 'Cc' for char in identity)
            for identity in reviewers) or
            any(not isinstance(token, str) or len(token) < 16 or
                token != token.strip() or token == TOKEN or
                token == os.getenv('DATAFORGE_MODEL_ADMIN_TOKEN', '')
                for token in tokens) or len(set(tokens)) != len(tokens)):
        return None
    supplied = environ.get('HTTP_AUTHORIZATION', '')
    for identity, token in reviewers.items():
        if hmac.compare_digest(supplied, f'Bearer {token}'):
            return identity
    return None


def _forecast_manifest_path() -> Path:
    """Resolve serving state inside the configured, independently scoped artifact directory."""
    artifacts_dir = Path(os.environ.get(
        'DATAFORGE_ARTIFACTS_DIR', Path(__file__).resolve().parent / 'artifacts')).resolve()
    return artifacts_dir / 'forecast_model.json'


def _demand_manifest_path() -> Path:
    """Resolve the promoted demand manifest inside its configured artifact root."""
    artifacts_dir = Path(os.environ.get(
        'DATAFORGE_ARTIFACTS_DIR', Path(__file__).resolve().parent / 'artifacts')).resolve()
    return artifacts_dir / 'demand_model.json'


def _promotion_candidate_for_run(model_name: str, run_id: str) -> tuple[Path, str] | None:
    """Resolve a pending candidate by identity without accepting caller paths."""
    artifacts_dir = Path(os.environ.get(
        'DATAFORGE_ARTIFACTS_DIR', Path(__file__).resolve().parent / 'artifacts')).resolve()
    candidate_dir = (artifacts_dir / 'candidates').resolve()
    if not candidate_dir.is_dir():
        return None
    matches = []
    for path in candidate_dir.glob('*.json'):
        try:
            resolved = path.resolve()
            if resolved.parent != candidate_dir:
                continue
            raw = resolved.read_bytes()
            candidate = json.loads(raw)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if (isinstance(candidate, dict) and candidate.get('model_name') == model_name and
                candidate.get('run_id') == run_id and
                candidate.get('promotion_status') == 'pending_approval'):
            digest = hashlib.sha256(raw).hexdigest()
            matches.append((resolved, f'sha256:{digest}'))
    return matches[0] if len(matches) == 1 else None


SUPPORTED_CURRENCIES = frozenset({'USD', 'EUR'})


def _cdc_consumer_lag() -> dict:
    """Expose Kafka end-offset minus committed sink offsets as records of backlog."""
    bootstrap = os.getenv('DATAFORGE_KAFKA_BOOTSTRAP', '127.0.0.1:29092')
    topic = os.getenv('DATAFORGE_KAFKA_TOPIC', 'dataforge.public.booking_events')
    group = os.getenv('DATAFORGE_KAFKA_CONSUMER_GROUP', 'dataforge-canonical-sink-v1')
    from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
    admin = None
    consumer = None
    try:
        admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=5000,
                                 client_id='dataforge-analytics-lag')
        consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False,
                                 request_timeout_ms=5000, consumer_timeout_ms=1000)
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            return {'state': 'unknown', 'topic': topic, 'consumer_group': group,
                    'backlog_records': None, 'reason': 'topic_unavailable'}
        assigned = [TopicPartition(topic, partition) for partition in sorted(partitions)]
        ends = consumer.end_offsets(assigned)
        beginnings = consumer.beginning_offsets(assigned)
        committed = admin.list_group_offsets(group).get(group, {})
        per_partition = {}
        for tp in assigned:
            offset = committed.get(tp)
            committed_offset = offset.offset if offset and offset.offset >= 0 else beginnings[tp]
            per_partition[str(tp.partition)] = {'committed_offset': committed_offset,
                                                'end_offset': ends[tp],
                                                'backlog_records': max(0, ends[tp] - committed_offset)}
        return {'state': 'available', 'topic': topic, 'consumer_group': group,
                'partitions': per_partition,
                'backlog_records': sum(part['backlog_records'] for part in per_partition.values())}
    except Exception:
        return {'state': 'unavailable', 'topic': topic, 'consumer_group': group,
                'backlog_records': None, 'reason': 'broker_unavailable'}
    finally:
        if consumer is not None:
            consumer.close()
        if admin is not None:
            admin.close()


def _query(start: str | None, end: str | None, currency_code: str = 'USD',
           limit: int = 100, after_date: str | None = None,
           expected_snapshot: dict | None = None) -> tuple[list[dict], dict, dict]:
    if not DATABASE_URL:
        raise RuntimeError("DATAFORGE_DATABASE_URL is required")
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError('invalid_analytics_limit')
    timeout_ms = _analytics_query_timeout_ms()
    with psycopg2.connect(DATABASE_URL) as connection:
        connection.set_session(isolation_level='REPEATABLE READ', readonly=True)
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("SELECT set_config('statement_timeout', %s, true)",
                           (f'{timeout_ms}ms',))
            cursor.execute(
                "SELECT event_date, currency_code, revenue_cents, paid_bookings, cancelled_bookings, source_events, updated_at "
                "FROM gold_daily_revenue WHERE currency_code=%s AND (%s IS NULL OR event_date >= %s::date) "
                "AND (%s IS NULL OR event_date <= %s::date) AND (%s IS NULL OR event_date > %s::date) "
                "ORDER BY event_date LIMIT %s",
                (currency_code, start, start, end, end, after_date, after_date, limit + 1),
            )
            fetched = [dict(row) for row in cursor.fetchall()]
            has_more = len(fetched) > limit
            rows = fetched[:limit]
            cursor.execute(
                "SELECT count(*) AS row_count, max(updated_at) AS updated_at "
                "FROM gold_daily_revenue WHERE currency_code=%s "
                "AND (%s IS NULL OR event_date >= %s::date) "
                "AND (%s IS NULL OR event_date <= %s::date)",
                (currency_code, start, start, end, end),
            )
            marker = cursor.fetchone()
    snapshot = {'row_count': marker['row_count'],
                'updated_at': marker['updated_at'].isoformat() if marker['updated_at'] else None}
    if expected_snapshot is not None and snapshot != expected_snapshot:
        raise ValueError('analytics_snapshot_changed')
    latest = marker['updated_at']
    watermark = _watermark_freshness(latest)
    freshness = {"latest_updated_at": latest.isoformat() if latest else None,
                 "stale": watermark['stale'], "watermark_status": watermark['status'],
                 "lag_seconds": watermark['lag_seconds'],
                 "stale_after_hours": STALE_AFTER_HOURS, "currency_code": currency_code,
                 'cdc': (_cdc_consumer_lag() if after_date is None
                         else {'state': 'not_checked', 'backlog_records': None})}
    for row in rows:
        row["event_date"] = row["event_date"].isoformat()
        row["updated_at"] = row["updated_at"].isoformat()
    page = {'limit': limit, 'has_more': has_more, 'snapshot': snapshot,
            'next_cursor': _encode_analytics_cursor(
                dataset_id='gold_daily_revenue', start=start, end=end,
                currency_code=currency_code, after_date=rows[-1]['event_date'],
                snapshot=snapshot)
            if has_more and rows else None}
    return rows, freshness, page


def _analytics_query_timeout_ms() -> int:
    raw = os.getenv('DATAFORGE_ANALYTICS_QUERY_TIMEOUT_MS', '5000')
    if not raw.isascii() or not raw.isdecimal() or len(raw) > 5:
        raise RuntimeError('invalid_analytics_query_timeout')
    timeout_ms = int(raw)
    if not 1 <= timeout_ms <= 60_000:
        raise RuntimeError('invalid_analytics_query_timeout')
    return timeout_ms


PORTFOLIO_MART_DATASETS = {
    'sales_performance': 'mart_sales_performance',
    'customer_analytics': 'mart_customer_analytics',
    'demand_daily': 'mart_demand_daily',
    'inventory_snapshot': 'mart_inventory_snapshot',
}
PORTFOLIO_MART_ORDER = {
    'sales_performance': 'date_key, product_key, currency_code',
    'customer_analytics': 'customer_key, currency_code',
    'demand_daily': 'date_key, product_key',
    'inventory_snapshot': 'date_key, product_key, warehouse_key',
}


def _portfolio_mart_query_params(query_string: str) -> tuple[str, int]:
    """Accept only a fixed mart name and a small bounded page size."""
    if len(query_string.encode('utf-8')) > 512:
        raise ValueError('portfolio_query_too_large')
    params = parse_qs(query_string, keep_blank_values=True)
    if set(params) - {'dataset', 'limit'}:
        raise ValueError('invalid_portfolio_query')
    if any(len(params.get(key, [])) > 1 for key in ('dataset', 'limit')):
        raise ValueError('invalid_portfolio_query')
    dataset = params.get('dataset', ['sales_performance'])[0]
    if dataset not in PORTFOLIO_MART_DATASETS:
        raise ValueError('unknown_portfolio_dataset')
    raw_limit = params.get('limit', ['100'])[0]
    if not raw_limit.isascii() or not raw_limit.isdecimal() or len(raw_limit) > 3:
        raise ValueError('invalid_portfolio_limit')
    limit = int(raw_limit)
    if not 1 <= limit <= 100:
        raise ValueError('invalid_portfolio_limit')
    return dataset, limit


def _portfolio_mart_rows(dataset: str, limit: int) -> list[dict]:
    """Read from one allowlisted current_* view; never accept SQL identifiers from callers."""
    if not DATABASE_URL:
        raise RuntimeError('portfolio_marts_database_unavailable')
    table = PORTFOLIO_MART_DATASETS[dataset]
    timeout_ms = _analytics_query_timeout_ms()
    with closing(psycopg2.connect(DATABASE_URL)) as connection, connection, connection.cursor() as cursor:
        cursor.execute('SET TRANSACTION READ ONLY')
        cursor.execute('SELECT set_config(%s, %s, true)',
                       ('statement_timeout', str(timeout_ms)))
        cursor.execute(
            f'SELECT * FROM dataforge_portfolio.current_{table} '
            f'ORDER BY {PORTFOLIO_MART_ORDER[dataset]} LIMIT %s', (limit,))
        names = [column.name for column in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]


def _demand_gold_rows(product_key: int) -> list[tuple[date, int]]:
    """Read only the latest published daily demand labels for one product."""
    if not DATABASE_URL:
        raise RuntimeError('demand_gold_database_unavailable')
    with closing(psycopg2.connect(DATABASE_URL)) as connection, connection, connection.cursor() as cursor:
        cursor.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        cursor.execute('SELECT set_config(%s, %s, true)',
                       ('statement_timeout', str(_analytics_query_timeout_ms())))
        cursor.execute('''SELECT date_key, ordered_units
                          FROM dataforge_portfolio.current_mart_demand_daily
                          WHERE product_key=%s ORDER BY date_key DESC LIMIT 14''',
                       (product_key,))
        return cursor.fetchall()


def _watermark_freshness(latest: datetime | None, now: datetime | None = None) -> dict:
    """Return a conservative freshness result for a timezone-aware watermark."""
    if latest is None:
        return {'status': 'unknown', 'stale': True, 'lag_seconds': None}
    if not isinstance(latest, datetime) or latest.tzinfo is None or latest.utcoffset() is None:
        return {'status': 'invalid', 'stale': True, 'lag_seconds': None}
    current = now or datetime.now(UTC)
    if current.tzinfo is None or current.utcoffset() is None:
        raise ValueError('freshness_clock_must_be_timezone_aware')
    age_seconds = (current - latest).total_seconds()
    if age_seconds < 0:
        return {'status': 'future', 'stale': True, 'lag_seconds': 0}
    return {'status': 'available', 'stale': age_seconds >= STALE_AFTER_HOURS * 3600,
            'lag_seconds': int(age_seconds)}


def _quality_summary() -> dict:
    if not DATABASE_URL:
        raise RuntimeError("DATAFORGE_DATABASE_URL is required")
    with psycopg2.connect(DATABASE_URL) as connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute("SELECT to_regclass('public.booking_event_rejects') IS NOT NULL AS batch_exists, to_regclass('public.cdc_quarantine_events') IS NOT NULL AS cdc_exists")
        tables = cursor.fetchone()
        batch_count = 0
        cdc_count = 0
        reasons: list[dict] = []
        if tables["batch_exists"]:
            cursor.execute("SELECT count(*) AS count FROM booking_event_rejects")
            batch_count = cursor.fetchone()["count"]
            cursor.execute("SELECT reject_reasons AS reason, count(*) AS count FROM booking_event_rejects GROUP BY reject_reasons ORDER BY count(*) DESC, reject_reasons LIMIT 20")
            reasons.extend({"source": "batch", **dict(row)} for row in cursor.fetchall())
        if tables["cdc_exists"]:
            cursor.execute("SELECT count(*) AS count FROM cdc_quarantine_events")
            cdc_count = cursor.fetchone()["count"]
            cursor.execute("SELECT reason, count(*) AS count FROM cdc_quarantine_events GROUP BY reason ORDER BY count(*) DESC, reason LIMIT 20")
            reasons.extend({"source": "cdc", **dict(row)} for row in cursor.fetchall())
    return {"batch_rejects": batch_count, "cdc_quarantined": cdc_count,
            "total_rejects": batch_count + cdc_count, "reasons": reasons}


def _fraud_risk_score(payload: dict) -> dict:
    """Transparent, bounded baseline score; never a payment decision."""
    required = {'amount_cents', 'currency_code', 'event_time', 'booking_id', 'event_id'}
    if not isinstance(payload, dict) or set(payload) != required:
        raise ValueError('invalid_risk_features')
    amount = payload['amount_cents']
    if type(amount) is not int or amount < 0 or amount > 10**12:
        raise ValueError('invalid_amount_cents')
    if payload['currency_code'] not in SUPPORTED_CURRENCIES:
        raise ValueError('invalid_currency_code')
    try:
        event_time = datetime.fromisoformat(payload['event_time'].replace('Z', '+00:00'))
    except (AttributeError, TypeError, ValueError) as error:
        raise ValueError('invalid_event_time') from error
    if event_time.tzinfo is None:
        raise ValueError('event_time_must_include_timezone')
    if not all(isinstance(payload[key], str) and 1 <= len(payload[key]) <= 128 for key in ('booking_id', 'event_id')):
        raise ValueError('invalid_identifiers')
    reasons = []
    score = 0
    if amount >= 500_000: score += 35; reasons.append('high_amount')
    elif amount >= 200_000: score += 15; reasons.append('elevated_amount')
    age_seconds = (datetime.now(timezone.utc) - event_time.astimezone(timezone.utc)).total_seconds()
    if age_seconds < -300: score += 30; reasons.append('future_event_time')
    elif age_seconds > 30 * 86400: score += 10; reasons.append('stale_event_time')
    score = min(score, 100)
    return {'risk_score': score, 'risk_band': 'high' if score >= 60 else 'review' if score >= 30 else 'low',
            'model_version': 'rules-v1', 'feature_version': 'booking-event-v1',
            'reason_codes': reasons, 'decision': 'manual_review' if score >= 30 else 'allow',
            'automated_block': False, 'training_labels_available': False}


def _fraud_model_score(payload: dict, manifest_path: Path) -> dict:
    """Serve a registered synthetic-label candidate without making an automated block decision."""
    required = {'amount_cents', 'currency_code', 'event_time', 'booking_id', 'event_id'}
    if not isinstance(payload, dict) or set(payload) != required:
        raise ValueError('invalid_risk_features')
    amount = payload['amount_cents']
    if type(amount) is not int or amount < 0 or amount > 10**12 or payload['currency_code'] not in SUPPORTED_CURRENCIES:
        raise ValueError('invalid_risk_features')
    try:
        event_time = datetime.fromisoformat(payload['event_time'].replace('Z', '+00:00'))
    except (AttributeError, TypeError, ValueError) as error:
        raise ValueError('invalid_risk_features') from error
    if event_time.tzinfo is None or not all(isinstance(payload[k], str) and 1 <= len(payload[k]) <= 128
                                            for k in ('booking_id', 'event_id')):
        raise ValueError('invalid_risk_features')
    manifest = json.loads(manifest_path.read_text())
    if 'paid_event_count' in manifest['features'] and not DATABASE_URL:
        raise ValueError('booking_history_unavailable')
    event_time = event_time.astimezone(timezone.utc)
    decision_time = _fraud_model_decision_time(event_time)
    snapshot = _aggregate_booking_feature_rows(payload['booking_id'], [{
        'event_type': 'paid', 'amount_cents': amount, 'currency_code': payload['currency_code'],
        'event_time': event_time, 'is_deleted': False,
    }], decision_time)
    if snapshot is None:
        raise ValueError('invalid_risk_features')
    snapshot = _validate_fraud_history_currency(snapshot)
    model_features = snapshot['features']
    # A history-trained model must not silently fall back to candidate-only features.
    # Score with canonical history and exclude a persisted copy of this candidate ID.
    if DATABASE_URL:
        from booking_feature_dataset import (
            require_feature_history_coverage, select_visible_event_versions,
            visible_feature_versions_query,
        )
        from psycopg2.extras import RealDictCursor
        with psycopg2.connect(DATABASE_URL) as connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
            require_feature_history_coverage(cursor, decision_time)
            query, params = visible_feature_versions_query(decision_time, payload['booking_id'])
            _execute_with_column_lineage(
                cursor, query, params, dataset_id='canonical_booking_event_versions',
            )
            history = [dict(row) for row in cursor.fetchall()]
        history = [row for row in select_visible_event_versions(history, decision_time)
                   if row['event_id'] != payload['event_id']]
        history.append({'event_type': 'paid', 'amount_cents': amount, 'currency_code': payload['currency_code'],
                        'event_time': event_time, 'is_deleted': False})
        snapshot = _aggregate_booking_feature_rows(payload['booking_id'], history, decision_time)
        if snapshot is None:
            raise ValueError('invalid_risk_features')
        snapshot = _validate_fraud_history_currency(snapshot)
        model_features = snapshot['features']
    import mlflow
    import mlflow.sklearn
    import pandas as pd
    mlflow.set_tracking_uri(manifest['tracking_uri'])
    model = mlflow.sklearn.load_model(manifest['model_uri'])
    probability = float(model.predict_proba(pd.DataFrame([model_features], columns=manifest['features']))[0][1])
    threshold = float(manifest['decision_threshold'])
    return {'risk_score': round(probability * 100), 'risk_probability': round(probability, 6),
            'feature_snapshot': {name: model_features[name] for name in manifest['features']} | {
                                 'feature_version': snapshot['feature_version'],
                                 'paid_event_count': model_features['paid_event_count'],
                                 'cancelled_event_count': model_features['cancelled_event_count'],
                                 'event_age_days': model_features['event_age_days'],
                                 'snapshot_as_of': snapshot['snapshot_as_of']},
            'risk_band': 'review' if probability >= threshold else 'low', 'decision_threshold': threshold,
            'model_version': f"{manifest['model_name']}:{manifest['model_version']}",
            'feature_version': manifest['feature_version'], 'reason_codes': ['model_probability_above_threshold']
            if probability >= threshold else [], 'decision': 'manual_review' if probability >= threshold else 'allow',
            'automated_block': False, 'training_labels_available': True, 'label_source': 'synthetic',
            'evaluation': manifest['holdout_metrics']}


def _fraud_model_decision_time(event_time: datetime) -> datetime:
    """Use the candidate event timestamp as the point-in-time feature cutoff."""
    if event_time.tzinfo is None:
        raise ValueError('event_time_must_include_timezone')
    return event_time.astimezone(timezone.utc)


def _dataset_lineage(dataset_id: str) -> dict:
    graph = {
        'raw_cdc_events': {'kind': 'bronze', 'depends_on': [], 'produced_by': 'Kafka CDC consumer'},
        'canonical_booking_events': {'kind': 'silver', 'depends_on': ['raw_cdc_events'], 'produced_by': 'scripts/cdc_consumer.py'},
        'canonical_booking_event_versions': {'kind': 'silver_history', 'depends_on': ['raw_cdc_events'],
                                             'produced_by': 'scripts/cdc_consumer.py',
                                             'grain': 'event_id,source_position'},
        'booking_facts': {'kind': 'gold_fact', 'depends_on': ['canonical_booking_events'],
                          'produced_by': 'Mage cdc_revenue_mart', 'grain': 'booking_id'},
        'cdc_gold_daily_revenue': {'kind': 'gold_mart', 'depends_on': ['booking_facts'],
                                   'produced_by': 'Mage cdc_revenue_mart',
                                   'grain': 'event_date,currency_code'},
        'gold_daily_revenue': {'kind': 'gold_mart', 'depends_on': ['booking_facts'],
                               'produced_by': 'Mage/dbt reconciliation',
                               'grain': 'event_date,currency_code'},
        'forecast_model': {'kind': 'ml_model', 'depends_on': ['gold_daily_revenue'], 'produced_by': 'train_forecast.py + MLflow'},
        'analytics_api': {'kind': 'serving', 'depends_on': ['gold_daily_revenue'], 'produced_by': 'analytics_server.py'},
        'risk_score': {'kind': 'serving',
                       'depends_on': ['canonical_booking_events', 'canonical_booking_event_versions'],
                       'produced_by': 'analytics_server.py rules-v1/booking-history-v1'},
        'booking_feature_store': {'kind': 'feature_store',
                                  'depends_on': ['canonical_booking_event_versions'],
                                  'produced_by': 'analytics_server.py booking-history-v1'},
    }
    manifest_path = Path(os.environ.get('DATAFORGE_DBT_MANIFEST_PATH',
                                        Path(__file__).resolve().parent / 'dbt/target/manifest.json'))
    manifest_status = 'missing'
    if manifest_path.is_file():
        manifest_status = 'invalid'
        try:
            manifest = json.loads(manifest_path.read_text())
            manifest_status = 'dataset_not_in_manifest'
            resources = {**manifest.get('nodes', {}), **manifest.get('sources', {})}
            matches = [(key, value) for key, value in resources.items()
                       if value.get('name') == dataset_id and
                       (value.get('resource_type') == 'model' or dataset_id not in graph)]
            if len(matches) > 1:
                manifest_status = 'ambiguous_dataset'
            if len(matches) == 1:
                unique_id, resource = matches[0]
                resource_names = {key: value.get('name') for key, value in resources.items()}
                parents = [resource_names[parent] for parent in resource.get('depends_on', {}).get('nodes', [])
                           if parent in resource_names]
                column_lineage = _dbt_column_lineage(resource, resources)
                visible_columns = []
                for column_name, column in resource.get('columns', {}).items():
                    if _lineage_column_is_sensitive(column_name, column):
                        continue
                    visible_columns.append(column_name)
                sensitive_columns = {
                    column_name.lower()
                    for item in resources.values()
                    for column_name, column in item.get('columns', {}).items()
                    if _lineage_column_is_sensitive(column_name, column)
                }
                visible_columns = [column_name for column_name in visible_columns
                                   if column_name.lower() not in sensitive_columns]
                visible_column_classifications = {
                    column_name: _lineage_metadata_value(
                        resource.get('columns', {}).get(column_name, {}),
                        'classification', 'unspecified')
                    for column_name in visible_columns
                }
                column_lineage, runtime_flag, column_kind = _merge_runtime_column_lineage(
                    dataset_id, column_lineage, sensitive_columns)
                manifest_status = 'loaded'
                return {'dataset_id': dataset_id, 'kind': resource.get('resource_type'),
                        'depends_on': parents, 'produced_by': resource.get('package_name', 'dbt'),
                        'dbt_unique_id': unique_id,
                        'columns': sorted(visible_columns),
                        'column_classification': visible_column_classifications,
                        'owner': _lineage_metadata_value(resource, 'owner', 'unassigned'),
                        'classification': _lineage_metadata_value(
                            resource, 'classification', 'unspecified'),
                        'retention': _lineage_metadata_value(resource, 'retention', 'unspecified'),
                        'grain': _lineage_metadata_value(resource, 'grain', 'unspecified'),
                        'manifest_generated_at': manifest.get('metadata', {}).get('generated_at'),
                        'manifest_status': manifest_status,
                        'lineage_version': 'dbt-manifest-v1',
                        'metadata_kind': 'dbt_manifest_dependency_graph',
                        'column_lineage': column_lineage,
                        'column_level_lineage': bool(column_lineage),
                        'column_lineage_has_wildcard_projection':
                            _dbt_has_wildcard_projection(resource),
                        'runtime_column_level_lineage': runtime_flag,
                        'column_lineage_kind': column_kind}
        except (OSError, json.JSONDecodeError, TypeError, AttributeError):
            pass
    if dataset_id not in graph:
        raise KeyError('dataset_not_found')
    node = graph[dataset_id]
    column_lineage, runtime_flag, column_kind = _merge_runtime_column_lineage(dataset_id, [])
    return {'dataset_id': dataset_id, **node,
            'manifest_status': manifest_status,
            'owner': _lineage_metadata_value(node, 'owner', 'unassigned'),
            'classification': _lineage_metadata_value(node, 'classification', 'unspecified'),
            'column_classification': {
                entry['column']: 'unspecified' for entry in column_lineage
            },
            'retention': _lineage_metadata_value(node, 'retention', 'unspecified'),
            'grain': _lineage_metadata_value(node, 'grain', 'unspecified'),
            'lineage_version': 'portfolio-lineage-v1',
            'metadata_kind': 'declared_pipeline_contract',
            'column_lineage': column_lineage,
            'column_level_lineage': bool(column_lineage),
            'column_lineage_has_wildcard_projection': False,
            'runtime_column_level_lineage': runtime_flag,
            'column_lineage_kind': column_kind}


def _lineage_metadata_value(resource: dict, key: str, default: str) -> str:
    """Expose non-empty governance metadata as plain strings only."""
    config = resource.get('config')
    candidates = (resource.get('meta'), config.get('meta') if isinstance(config, dict) else None,
                  resource)
    for metadata in candidates:
        value = metadata.get(key) if isinstance(metadata, dict) else None
        if isinstance(value, str) and value.strip():
            return value.strip()
    return default


def _lineage_column_is_sensitive(column_name: str, column: dict) -> bool:
    # SQL/warehouse schemas may preserve camelCase identifiers. Normalize word
    # boundaries before matching the same denylist used for snake_case fields.
    normalized_name = re.sub(r'([a-z0-9])([A-Z])', r'\1_\2', column_name).lower()
    metadata = column.get('meta')
    classification = (metadata.get('classification', '')
                      if isinstance(metadata, dict) else '')
    classification = classification.strip().lower() if isinstance(classification, str) else ''
    sensitive_labels = {'restricted', 'confidential', 'pii', 'sensitive', 'secret'}
    classification_tokens = set(re.findall(r'[a-z0-9]+', classification))
    return (bool(classification_tokens & sensitive_labels) or
            bool(re.search(
                r'(^|_)(email|phone|address|token|password|secret|customer_id|first_name|last_name|'
                r'ssn|social_security_number|national_id|tax_id|dob|birth_date|date_of_birth|'
                r'credit_card|card_number|iban|bank_account|ip_address|device_id)(_|$)',
                normalized_name, re.IGNORECASE)))


def _dbt_has_wildcard_projection(resource: dict) -> bool:
    """Flag SELECT * projections whose output dependencies cannot be enumerated safely."""
    code = resource.get('compiled_code')
    if not code:
        return False
    try:
        from sqlglot import exp, parse_one
        tree = parse_one(code, read='postgres')
    except Exception:
        return False
    return any(
        isinstance(projection, exp.Star) or
        (isinstance(projection, exp.Column) and projection.is_star)
        for select in tree.find_all(exp.Select)
        for projection in select.expressions
    )


def _dbt_column_lineage(resource: dict, resources: dict) -> list[dict]:
    """Resolve output-to-input column references from dbt compiled SQL and manifest schemas."""
    try:
        from sqlglot import exp, parse_one
        code = resource.get('compiled_code') or resource.get('raw_code')
        if not code:
            return []
        tree = parse_one(code, read='postgres')
        schema_candidates: dict[str, list[dict]] = {}
        for item in resources.values():
            name = item.get('name')
            if name and item.get('columns'):
                schema_candidates.setdefault(name.lower(), []).append(
                    {column.lower(): definition for column, definition in item['columns'].items()})
        # A table name shared by multiple manifest resources is not enough to
        # attribute an unqualified SQL reference to one source.
        schemas = {name: candidates[0] for name, candidates in schema_candidates.items()
                   if len(candidates) == 1}
        ctes = {cte.alias_or_name.lower(): cte.this for cte in tree.find_all(exp.CTE)}

        def resolve_select(select, stack=()):
            if not isinstance(select, exp.Select):
                return {}
            aliases = {}
            for table in select.find_all(exp.Table):
                if table.find_ancestor(exp.Select) is select:
                    aliases[table.alias_or_name.lower()] = table.name.lower()
            physical_sources = {name for name in aliases.values() if name not in ctes}
            resolved = {}
            for projection in select.expressions:
                output_name = projection.alias_or_name
                if not output_name:
                    continue
                inputs = []
                for column in projection.find_all(exp.Column):
                    column_name = column.name.lower()
                    qualifier = column.table.lower() if column.table else None
                    source_name = aliases.get(qualifier) if qualifier else None
                    if source_name in ctes and source_name not in stack:
                        inputs.extend(resolve_select(ctes[source_name], (*stack, source_name)).get(column_name, []))
                        continue
                    if source_name is None:
                        candidates = [name for name in physical_sources
                                      if column_name in schemas.get(name, {})]
                        source_name = candidates[0] if len(candidates) == 1 else None
                    if source_name and column_name in schemas.get(source_name, {}):
                        definition = schemas[source_name][column_name]
                        if not _lineage_column_is_sensitive(column_name, definition):
                            inputs.append({'dataset_id': source_name, 'column': column_name})
                unique = {(item['dataset_id'], item['column']): item for item in inputs}
                if unique:
                    resolved[output_name.lower()] = list(unique.values())
            return resolved

        resolved = resolve_select(tree)
        visible_output = {name.lower() for name, definition in resource.get('columns', {}).items()
                          if not _lineage_column_is_sensitive(name, definition)}
        return [{'column': name, 'depends_on': dependencies} for name, dependencies in resolved.items()
                if name in visible_output]
    except Exception:
        return []


def _aggregate_booking_feature_rows(booking_id: str, rows: list[dict], as_of: datetime) -> dict | None:
    """Point-in-time feature definition for canonical booking events."""
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError('as_of_must_include_timezone')
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get('is_deleted'), bool):
            raise ValueError('invalid_booking_event')
        event_time = row.get('event_time')
        if (not isinstance(event_time, datetime) or event_time.tzinfo is None or
                event_time.utcoffset() is None):
            raise ValueError('event_time_must_include_timezone')
    eligible = [row for row in rows if not row.get('is_deleted') and row['event_time'] <= as_of]
    if not eligible:
        return None
    for row in eligible:
        amount = row.get('amount_cents')
        if (row.get('event_type') not in {'paid', 'cancelled'} or
                row.get('currency_code') not in SUPPORTED_CURRENCIES or
                isinstance(amount, bool) or not isinstance(amount, Integral) or
                amount < 0 or amount > 2**63 - 1):
            raise ValueError('invalid_booking_event')
    paid = [row for row in eligible if row['event_type'] == 'paid']
    cancelled = [row for row in eligible if row['event_type'] == 'cancelled']
    currencies = {row['currency_code'] for row in eligible}
    event_times = [row['event_time'] for row in eligible]
    multiple_currencies = len(currencies) > 1
    paid_amount_cents = (None if multiple_currencies
                         else sum(int(row['amount_cents']) for row in paid))
    if paid_amount_cents is not None and paid_amount_cents > 2**63 - 1:
        raise ValueError('invalid_booking_event')
    event_age_days = max(0, int((as_of - max(event_times)).total_seconds() // 86400))
    return {'booking_id': booking_id, 'features': {
                'paid_event_count': len(paid), 'cancelled_event_count': len(cancelled),
                'paid_amount_cents': paid_amount_cents,
                'currency_code': next(iter(currencies)) if not multiple_currencies else None,
                'multiple_currencies': multiple_currencies,
                'event_age_days': event_age_days,
                'first_event_at': min(event_times).isoformat(), 'last_event_at': max(event_times).isoformat()},
            'feature_version': 'booking-history-v1', 'source_dataset': 'canonical_booking_events',
            'snapshot_as_of': as_of.isoformat(), 'computed_at': datetime.now(timezone.utc).isoformat()}


def _validate_fraud_history_currency(snapshot: dict | None) -> dict:
    """Reject model features whose paid cents combine multiple currencies."""
    if snapshot is None:
        raise ValueError('invalid_risk_features')
    if snapshot['features']['multiple_currencies']:
        raise ValueError('mixed_currency_booking_history')
    return snapshot


def _booking_feature_vector(booking_id: str, as_of: datetime | None = None) -> dict | None:
    if not DATABASE_URL:
        raise RuntimeError('feature_store_unavailable')
    if not isinstance(booking_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', booking_id):
        raise ValueError('invalid_booking_id')
    as_of = as_of or datetime.now(timezone.utc)
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError('as_of_must_include_timezone')
    from booking_feature_dataset import (
        require_feature_history_coverage, select_visible_event_versions,
        visible_feature_versions_query,
    )
    with psycopg2.connect(DATABASE_URL) as connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
        require_feature_history_coverage(cursor, as_of)
        query, params = visible_feature_versions_query(as_of, booking_id)
        _execute_with_column_lineage(
            cursor, query, params, dataset_id='canonical_booking_event_versions',
        )
        rows = [dict(row) for row in cursor.fetchall()]
    return _aggregate_booking_feature_rows(
        booking_id, select_visible_event_versions(rows, as_of), as_of)


def _monitoring_db() -> Path:
    path = Path(os.getenv('DATAFORGE_MONITORING_DB', str(Path(__file__).resolve().parent / 'artifacts/model_monitoring.sqlite3')))
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def _record_forecast_observation(history: list[float], model_version: str, target_date: str) -> None:
    history = _validate_forecast_window(history)
    try:
        parsed_target_date = date.fromisoformat(target_date)
    except (TypeError, ValueError) as error:
        raise ValueError('invalid_forecast_observation') from error
    if parsed_target_date.isoformat() != target_date or not str(model_version):
        raise ValueError('invalid_forecast_observation')
    with sqlite3.connect(_monitoring_db()) as db:
        db.execute('''CREATE TABLE IF NOT EXISTS forecast_observations(
            id text PRIMARY KEY, created_at text NOT NULL DEFAULT CURRENT_TIMESTAMP,
            target_date text NOT NULL, model_version text NOT NULL, history_json text NOT NULL)''')
        db.execute('INSERT INTO forecast_observations(id,target_date,model_version,history_json) VALUES(?,?,?,?)',
                   (str(uuid.uuid4()), target_date, str(model_version), json.dumps(history)))


def _clear_forecast_observations(model_version: str) -> int:
    """Drop stale covariate windows when a model version becomes champion again."""
    with sqlite3.connect(_monitoring_db()) as db:
        db.execute('''CREATE TABLE IF NOT EXISTS forecast_observations(
            id text PRIMARY KEY, created_at text NOT NULL DEFAULT CURRENT_TIMESTAMP,
            target_date text NOT NULL, model_version text NOT NULL, history_json text NOT NULL)''')
        cursor = db.execute('DELETE FROM forecast_observations WHERE model_version=?', (str(model_version),))
        return cursor.rowcount


def _forecast_drift_summary(manifest: dict) -> dict:
    training_end = date.fromisoformat(manifest['train_end'])
    labels_available = _forecast_labels_available(training_end)
    fixture = Path(__file__).resolve().parent / 'fixtures/forecast_daily_revenue.csv'
    with fixture.open(newline='') as handle:
        reference = [float(row['revenue_cents']) for row in csv.DictReader(handle)
                     if date.fromisoformat(row['event_date']) <= training_end]
    with sqlite3.connect(_monitoring_db()) as db:
        db.execute('''CREATE TABLE IF NOT EXISTS forecast_observations(
            id text PRIMARY KEY, created_at text NOT NULL DEFAULT CURRENT_TIMESTAMP,
            target_date text NOT NULL, model_version text NOT NULL, history_json text NOT NULL)''')
        observations = db.execute(
            '''SELECT target_date,created_at,rowid,history_json FROM forecast_observations
                WHERE model_version=? ORDER BY created_at,rowid''',
            (str(manifest['model_version']),)).fetchall()
    try:
        windows = _unique_forecast_windows(observations)
    except (TypeError, ValueError, json.JSONDecodeError):
        return {'model_version': manifest['model_version'], 'reference_observations': len(reference),
                'prediction_windows': len({row[0] for row in observations}), 'observed_history_values': 0,
                'labels_available': labels_available, 'metric': 'revenue_history_population_stability_index',
                'status': 'unknown', 'reason': 'invalid_observation_window'}
    observed = [float(value) for window in windows for value in window]
    result = {'model_version': manifest['model_version'], 'reference_observations': len(reference),
              'prediction_windows': len(windows), 'observed_history_values': len(observed),
              'labels_available': labels_available,
              'metric': 'revenue_history_population_stability_index'}
    if len(reference) < 30 or len(windows) < 5:
        return {**result, 'status': 'unknown', 'reason': 'insufficient_reference_or_prediction_windows'}
    ordered = sorted(reference)
    boundaries = [ordered[int((len(ordered) - 1) * fraction)] for fraction in (0.2, 0.4, 0.6, 0.8)]
    def proportions(values: list[float]) -> list[float]:
        counts = [0, 0, 0, 0, 0]
        for value in values:
            index = sum(value > boundary for boundary in boundaries)
            counts[index] += 1
        return [count / len(values) for count in counts]
    expected, actual = proportions(reference), proportions(observed)
    epsilon = 1e-6
    psi = sum((max(a, epsilon) - max(e, epsilon)) * math.log(max(a, epsilon) / max(e, epsilon))
              for e, a in zip(expected, actual))
    try:
        threshold = float(os.getenv('DATAFORGE_DRIFT_PSI_THRESHOLD', '0.25'))
    except ValueError:
        return {**result, 'status': 'unknown', 'reason': 'invalid_drift_threshold'}
    if not math.isfinite(threshold) or threshold <= 0:
        return {**result, 'status': 'unknown', 'reason': 'invalid_drift_threshold'}
    return {**result, 'status': 'drift' if psi >= threshold else 'stable', 'psi': round(psi, 6),
            'threshold': threshold, 'reference_bin_proportions': expected, 'observed_bin_proportions': actual}


def _forecast_labels_available(training_end: date, currency_code: str = 'USD',
                               as_of: date | None = None) -> bool:
    """Require 30 contiguous observed Gold days after the trained-through date."""
    if not DATABASE_URL:
        return False
    if as_of is None:
        as_of = datetime.now(UTC).date()
    if (not isinstance(training_end, date) or isinstance(training_end, datetime) or
            not isinstance(as_of, date) or isinstance(as_of, datetime)):
        return False
    try:
        with psycopg2.connect(DATABASE_URL) as connection:
            connection.set_session(isolation_level='REPEATABLE READ', readonly=True)
            with connection.cursor() as cursor:
                cursor.execute('''SELECT count(DISTINCT event_date),min(event_date),max(event_date)
                                    FROM public.gold_daily_revenue
                                   WHERE currency_code=%s AND event_date>%s::date
                                     AND event_date<=%s::date''',
                               (currency_code, training_end, as_of))
                count, first_date, latest_date = cursor.fetchone()
        if not count or first_date is None or latest_date is None:
            return False
        if isinstance(latest_date, datetime):
            latest_date = latest_date.date()
        if isinstance(first_date, datetime):
            first_date = first_date.date()
        calendar_days = (latest_date - training_end).days
        return (latest_date <= as_of and calendar_days >= 30 and count == calendar_days and
                first_date == training_end + timedelta(days=1))
    except Exception:
        return False


def _unique_forecast_windows(observations: list[tuple]) -> list[list[float]]:
    """Keep the newest observed forecast window for each target date."""
    latest: dict[str, tuple[str, int, str]] = {}
    for target_date, created_at, insertion_order, history_json in observations:
        candidate = (created_at, int(insertion_order), history_json)
        if target_date not in latest or candidate[:2] > latest[target_date][:2]:
            latest[target_date] = candidate
    return [_validate_forecast_window(json.loads(latest[target_date][2]))
            for target_date in sorted(latest)]


def _validate_forecast_window(history: object) -> list[float]:
    """Validate a complete daily-history window before storing or comparing it."""
    if (not isinstance(history, list) or len(history) != 14 or
            any(type(value) not in (int, float) or value < 0 or
                (type(value) is float and not math.isfinite(value)) for value in history)):
        raise ValueError('invalid_forecast_observation')
    return [float(value) for value in history]


class ModelRollbackCommitError(RuntimeError):
    """Expose rollback failure without claiming compensation completed."""

    def __init__(self, outcome: str, compensation_failures: list[str] | None = None):
        self.outcome = outcome
        self.compensation_failures = tuple(compensation_failures or ())
        message = 'model_rollback_state_unknown' if outcome == 'unknown' else 'model_rollback_commit_failed'
        super().__init__(message)


def _champion_alias_version(client, model_name: str) -> str | None:
    from mlflow.exceptions import MlflowException

    try:
        return str(client.get_model_version_by_alias(model_name, 'champion').version)
    except MlflowException as error:
        if (str(error.error_code) == 'INVALID_PARAMETER_VALUE' and
                'alias champion not found' in str(error)):
            return None
        raise


def _rollback_candidate_manifest(artifacts_dir: Path, model_name: str, model_version: int,
                                 run_id: str, tracking_uri: str) -> dict:
    """Resolve the unique validated candidate manifest for a rollback target."""
    candidate_dir = (artifacts_dir / 'candidates').resolve()
    matches = []
    from retraining import _candidate_feature_contract_is_valid

    if not candidate_dir.is_dir():
        raise RuntimeError('target_model_contract_unavailable')
    for path in candidate_dir.glob('*.json'):
        try:
            resolved = path.resolve()
            if resolved.parent != candidate_dir:
                if path.stem == run_id:
                    raise RuntimeError('target_model_contract_unavailable')
                continue
            candidate = json.loads(resolved.read_text())
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            if path.stem == run_id:
                raise RuntimeError('target_model_contract_unavailable') from None
            continue
        if not isinstance(candidate, dict) or candidate.get('run_id') != run_id:
            continue
        if (candidate.get('model_name') != model_name or
                candidate.get('tracking_uri') != tracking_uri or
                str(candidate.get('model_version')) != str(model_version) or
                candidate.get('candidate_path') != str(resolved) or
                candidate.get('artifacts_dir') != str(artifacts_dir.resolve()) or
                not _candidate_feature_contract_is_valid(candidate)):
            raise RuntimeError('target_model_contract_unavailable')
        matches.append(candidate)
    if len(matches) != 1:
        raise RuntimeError('target_model_contract_unavailable')
    return matches[0]


def _rollback_forecast_model(model_name: str, target_version: int, expected_current_version: int) -> dict:
    if (model_name != 'DataForgeDailyRevenue' or type(target_version) is not int or target_version < 1 or
            type(expected_current_version) is not int or expected_current_version < 1):
        raise ValueError('unsupported_model_or_version')
    manifest_path = _forecast_manifest_path()
    if not manifest_path.is_file():
        raise RuntimeError('model_manifest_unavailable')
    with _model_rollback_lock(manifest_path):
        previous = json.loads(manifest_path.read_text())
        if str(previous.get('model_version')) != str(expected_current_version):
            raise RuntimeError('model_alias_revision_conflict')
        import mlflow
        import mlflow.sklearn
        mlflow.set_tracking_uri(previous['tracking_uri'])
        client = mlflow.tracking.MlflowClient()
        try:
            candidate = client.get_model_version(model_name, str(target_version))
            if str(candidate.version) != str(target_version):
                raise RuntimeError('target_model_version_mismatch')
            model = mlflow.sklearn.load_model(candidate.source)
            if not hasattr(model, 'predict'):
                raise RuntimeError('target_model_not_predictable')
            if _champion_alias_version(client, model_name) != str(expected_current_version):
                raise RuntimeError('model_alias_revision_conflict')
            target_manifest = _rollback_candidate_manifest(
                manifest_path.parent, model_name, target_version, candidate.run_id,
                previous.get('tracking_uri'))
            updated = {**target_manifest, 'promotion_status': 'promoted',
                       'model_version': int(candidate.version), 'model_uri': candidate.source,
                       'run_id': candidate.run_id, 'rollback_from_model_version': expected_current_version}
            run = client.get_run(candidate.run_id)
            updated['metrics'] = dict(run.data.metrics)
        except Exception as error:
            if isinstance(error, RuntimeError) and str(error) in {
                    'model_alias_revision_conflict', 'target_model_version_mismatch',
                    'target_model_not_predictable', 'target_model_contract_unavailable'}:
                raise
            raise RuntimeError('target_model_unavailable') from error
        temp_path = manifest_path.with_suffix('.json.tmp')
        manifest_replaced = False
        alias_attempted = False
        try:
            alias_attempted = True
            client.set_registered_model_alias(model_name, 'champion', str(target_version))
            temp_path.write_text(json.dumps(updated, indent=2) + '\n')
            temp_path.replace(manifest_path)
            manifest_replaced = True
            cleared_windows = _clear_forecast_observations(str(target_version))
        except Exception:
            compensation_failures = []
            try:
                temp_path.unlink(missing_ok=True)
            except OSError:
                compensation_failures.append('temporary_artifact_cleanup_failed')
            if manifest_replaced:
                try:
                    temp_path.write_text(json.dumps(previous, indent=2) + '\n')
                    temp_path.replace(manifest_path)
                except Exception:
                    compensation_failures.append('manifest_restore_failed')
                    try:
                        temp_path.unlink(missing_ok=True)
                    except OSError:
                        compensation_failures.append('temporary_artifact_cleanup_failed')
            if alias_attempted:
                try:
                    client.set_registered_model_alias(
                        model_name, 'champion', str(previous['model_version']))
                    actual_alias = _champion_alias_version(client, model_name)
                    if actual_alias != str(previous['model_version']):
                        compensation_failures.append('alias_restore_failed')
                except Exception:
                    compensation_failures.append('alias_restore_failed')
            if compensation_failures:
                raise ModelRollbackCommitError('unknown', compensation_failures) from None
            raise ModelRollbackCommitError('not_rolled_back') from None
        audit_path = manifest_path.parent / 'model_rollback_audit.jsonl'
        audit_record = {'created_at': datetime.now(timezone.utc).isoformat(), 'model_name': model_name,
                        'from_version': previous.get('model_version'), 'to_version': int(candidate.version),
                        'run_id': candidate.run_id, 'cleared_monitoring_windows': cleared_windows,
                        'outcome': 'succeeded', 'audit_status': 'recorded'}
        try:
            with audit_path.open('a') as handle:
                handle.write(json.dumps(audit_record) + '\n')
                handle.flush()
                os.fsync(handle.fileno())
        except OSError:
            audit_record['audit_status'] = 'write_failed'
        return audit_record


def _pipeline_run(payload: dict, request_key: str) -> tuple[int, dict]:
    if not isinstance(payload, dict):
        return 422, {"error": "unsupported_pipeline_request"}
    pipeline_name = payload.get("pipeline_name")
    replay_window = payload.get('replay_window')
    if pipeline_name not in {'transport_revenue', 'cdc_revenue_mart'} or set(payload) - {"pipeline_name", "replay_window"}:
        return 422, {"error": "unsupported_pipeline_request"}
    if pipeline_name == 'transport_revenue' and replay_window is not None:
        return 422, {'error': 'replay_window_not_supported_for_pipeline'}
    if pipeline_name == 'cdc_revenue_mart' and replay_window is None:
        return 422, {'error': 'replay_window_required'}
    normalized_window = None
    if replay_window is not None:
        if pipeline_name != 'cdc_revenue_mart' or not isinstance(replay_window, dict) or set(replay_window) != {'start_date', 'end_date'}:
            return 422, {'error': 'invalid_replay_window'}
        try:
            start_date = date.fromisoformat(replay_window['start_date'])
            end_date = date.fromisoformat(replay_window['end_date'])
        except (TypeError, ValueError):
            return 422, {'error': 'invalid_replay_window'}
        if (start_date.isoformat() != replay_window['start_date'] or
                end_date.isoformat() != replay_window['end_date']):
            return 422, {'error': 'invalid_replay_window'}
        if start_date > end_date or (end_date - start_date).days + 1 > MAX_REPLAY_WINDOW_CALENDAR_DAYS:
            return 422, {'error': 'replay_window_out_of_bounds'}
        normalized_window = {'start_date': start_date.isoformat(), 'end_date': end_date.isoformat()}
    if not DATABASE_URL:
        raise RuntimeError("DATAFORGE_DATABASE_URL is required")
    timeout_seconds, lease_seconds = _pipeline_limits()
    request_descriptor = {'pipeline_name': pipeline_name}
    if normalized_window:
        request_descriptor['replay_window'] = normalized_window
    request_hash = hashlib.sha256(json.dumps(request_descriptor, sort_keys=True).encode()).hexdigest()
    caller_hash = hashlib.sha256(environ_token().encode()).hexdigest()
    run_id = str(uuid.uuid4())
    with psycopg2.connect(DATABASE_URL) as connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute("""INSERT INTO data_pipeline_runs
                (run_id,idempotency_key,request_hash,pipeline_name,status,requested_by_hash,failure_kind)
            VALUES (%s,%s,%s,%s,'running',%s,NULL)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING run_id,status,request_hash,pipeline_name,started_at,finished_at,exit_code,failure_kind""",
            (run_id, request_key, request_hash, pipeline_name, caller_hash))
        existing = cursor.fetchone()
        created = existing is not None
        if not created:
            cursor.execute("""SELECT run_id,status,request_hash,pipeline_name,requested_by_hash,started_at,finished_at,exit_code,failure_kind,
                                      clock_timestamp() AS database_now
                               FROM data_pipeline_runs WHERE idempotency_key=%s FOR UPDATE""", (request_key,))
            existing = cursor.fetchone()
            decision = _existing_pipeline_decision(
                existing, request_hash, caller_hash, lease_seconds,
                now=existing['database_now'] if existing else None)
            if decision is not None:
                return decision
            cursor.execute("""UPDATE data_pipeline_runs SET run_id=%s,status='running',started_at=now(),
                                      finished_at=NULL,exit_code=NULL,failure_kind=NULL
                               WHERE idempotency_key=%s""", (run_id, request_key))
            created = True

    if not created:
        return 202, {"run_id": str(existing["run_id"]), "pipeline_name": pipeline_name, "status": "running"}
    executable = os.getenv("DATAFORGE_MAGE_BIN", "mage")
    try:
        child_env = os.environ.copy()
        child_env.pop('DATAFORGE_REPLAY_START_DATE', None)
        child_env.pop('DATAFORGE_REPLAY_END_DATE', None)
        if normalized_window:
            child_env['DATAFORGE_REPLAY_START_DATE'] = normalized_window['start_date']
            child_env['DATAFORGE_REPLAY_END_DATE'] = normalized_window['end_date']
        completed = subprocess.run([executable, "run", ".", pipeline_name, "--test"],
                                   cwd=Path(__file__).resolve().parent, env=child_env,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                   timeout=timeout_seconds)
        exit_code = completed.returncode
        failure_kind = None if exit_code == 0 else 'process_exit'
    except (OSError, subprocess.TimeoutExpired) as error:
        exit_code, failure_kind = _pipeline_exception_result(error)
    except Exception as error:
        exit_code, failure_kind = _pipeline_exception_result(error)
    status = "succeeded" if exit_code == 0 else "failed"
    with psycopg2.connect(DATABASE_URL) as connection, connection.cursor() as cursor:
        cursor.execute("""UPDATE data_pipeline_runs SET status=%s,finished_at=now(),exit_code=%s,failure_kind=%s
                           WHERE idempotency_key=%s AND run_id=%s""",
                       (status, exit_code, failure_kind, request_key, run_id))
    result = {"run_id": str(run_id), "pipeline_name": pipeline_name, "status": status,
              "exit_code": exit_code, "failure_kind": failure_kind}
    if normalized_window:
        result['replay_window'] = normalized_window
    return (201 if exit_code == 0 else 502), result


def _pipeline_limits() -> tuple[int, int]:
    """Read positive pipeline timeout and lease settings."""
    try:
        timeout = int(os.getenv('DATAFORGE_PIPELINE_TIMEOUT_SECONDS', '600'))
        lease = int(os.getenv('DATAFORGE_PIPELINE_LEASE_SECONDS', '900'))
    except ValueError as error:
        raise RuntimeError('invalid_pipeline_limits') from error
    if timeout <= 0 or lease <= 0:
        raise RuntimeError('invalid_pipeline_limits')
    if lease <= timeout:
        raise RuntimeError('pipeline_lease_must_exceed_timeout')
    return timeout, lease


def _pipeline_exception_result(error: Exception) -> tuple[int, str]:
    """Map runner failures to safe diagnostics without returning subprocess output."""
    if isinstance(error, subprocess.TimeoutExpired):
        return 124, 'timeout'
    if isinstance(error, FileNotFoundError):
        return 127, 'executable_not_found'
    if isinstance(error, PermissionError):
        return 126, 'executable_not_runnable'
    if isinstance(error, OSError):
        return 125, 'execution_error'
    return 125, 'execution_error'


def _existing_pipeline_decision(existing: dict | None, request_hash: str,
                                caller_hash: str, lease_seconds: int,
                                now: datetime | None = None) -> tuple[int, dict] | None:
    """Return an idempotent response or None when an expired run can be reclaimed."""
    if existing is None:
        return 404, {'error': 'pipeline_run_not_found'}
    if not hmac.compare_digest(existing['requested_by_hash'], caller_hash):
        return 404, {'error': 'pipeline_run_not_found'}
    if existing['request_hash'] != request_hash:
        return 409, {'error': 'idempotency_key_payload_conflict'}
    if existing['status'] != 'running':
        response_fields = ('run_id', 'pipeline_name', 'status', 'started_at',
                           'finished_at', 'exit_code', 'failure_kind')
        return 200, {
            key: (value.isoformat() if hasattr(value, 'isoformat')
                  else str(value) if key == 'run_id' else value)
            for key, value in existing.items() if key in response_fields
        }
    now = now or datetime.now(timezone.utc)
    started_at = existing['started_at']
    if started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    age_seconds = (now.astimezone(timezone.utc) - started_at.astimezone(timezone.utc)).total_seconds()
    if age_seconds < lease_seconds:
        return 202, {'run_id': str(existing['run_id']),
                     'pipeline_name': existing['pipeline_name'], 'status': 'running'}
    return None


def environ_token() -> str:
    return os.environ.get("DATAFORGE_ANALYTICS_TOKEN", "")


def _parse_analytics_date(value: str | None) -> date | None:
    if not value:
        return None
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError('date_must_use_yyyy_mm_dd')
    return parsed


def _analytics_query_params(query_string: str) -> tuple[str | None, str | None, str, str, int, str | None]:
    """Parse the BI query contract and reject ambiguous duplicate filters."""
    if len(query_string.encode('utf-8')) > 2048:
        raise ValueError('analytics_query_too_large')
    params = parse_qs(query_string, keep_blank_values=True)
    if set(params) - {'start', 'end', 'from', 'to', 'currency_code', 'dataset', 'limit', 'cursor'}:
        raise ValueError('unknown_analytics_parameter')
    if any(len(params.get(key, [])) > 1
           for key in ('start', 'end', 'from', 'to', 'currency_code', 'dataset', 'limit', 'cursor')):
        raise ValueError('duplicate_analytics_parameter')
    start_value = params.get('start', [None])[0]
    from_value = params.get('from', [None])[0]
    end_value = params.get('end', [None])[0]
    to_value = params.get('to', [None])[0]
    if start_value and from_value or end_value and to_value:
        raise ValueError('duplicate_analytics_parameter')
    start = start_value or from_value or None
    end = end_value or to_value or None
    currency_code = (params.get('currency_code', ['USD'])[0] or '').upper()
    if currency_code not in SUPPORTED_CURRENCIES:
        raise ValueError('unsupported_currency')
    dataset_id = params.get('dataset', ['gold_daily_revenue'])[0]
    if dataset_id != 'gold_daily_revenue':
        raise ValueError('unknown_analytics_dataset')
    raw_limit = params.get('limit', ['100'])[0]
    if len(raw_limit) > 3 or not raw_limit.isascii() or not raw_limit.isdecimal():
        raise ValueError('invalid_analytics_limit')
    limit = int(raw_limit)
    if not 1 <= limit <= 100:
        raise ValueError('invalid_analytics_limit')
    cursor = params.get('cursor', [None])[0]
    if cursor == '':
        cursor = None
    return start, end, currency_code, dataset_id, limit, cursor


def _booking_feature_query_params(query_string: str) -> tuple[str, datetime | None]:
    if len(query_string.encode('utf-8')) > 2048:
        raise ValueError('invalid_feature_query')
    params = parse_qs(query_string, keep_blank_values=True)
    if set(params) - {'booking_id', 'as_of'}:
        raise ValueError('invalid_feature_query')
    if any(len(params.get(key, [])) > 1 for key in ('booking_id', 'as_of')):
        raise ValueError('invalid_feature_query')
    booking_id = params.get('booking_id', [''])[0]
    as_of_text = params.get('as_of', [None])[0]
    if not as_of_text:
        return booking_id, None
    try:
        as_of = datetime.fromisoformat(as_of_text.replace('Z', '+00:00'))
    except (TypeError, ValueError):
        raise ValueError('invalid_feature_as_of') from None
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError('invalid_feature_as_of')
    return booking_id, as_of


def _encode_analytics_cursor(*, dataset_id: str, start: str | None, end: str | None,
                             currency_code: str, after_date: str,
                             snapshot: dict) -> str:
    if not TOKEN:
        raise ValueError('analytics_cursor_signing_unavailable')
    payload = json.dumps({'v': 2, 'dataset': dataset_id, 'start': start, 'end': end,
                          'currency_code': currency_code, 'after': after_date,
                          'snapshot': snapshot},
                         sort_keys=True, separators=(',', ':')).encode()
    signature = hmac.new(TOKEN.encode(), payload, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(payload + b'.' + signature).decode().rstrip('=')


def _decode_analytics_cursor(cursor: str, *, dataset_id: str, start: str | None,
                             end: str | None, currency_code: str) -> tuple[str, dict]:
    try:
        if not TOKEN or len(cursor) > 1024:
            raise ValueError
        padded = cursor + '=' * (-len(cursor) % 4)
        raw = base64.b64decode(padded.encode(), altchars=b'-_', validate=True)
        signature_size = hashlib.sha256().digest_size
        if len(raw) <= signature_size or raw[-signature_size - 1] != ord('.'):
            raise ValueError
        payload = raw[:-signature_size - 1]
        signature = raw[-signature_size:]
        expected = hmac.new(TOKEN.encode(), payload, hashlib.sha256).digest()
        if not hmac.compare_digest(signature, expected):
            raise ValueError
        decoded = json.loads(payload)
        if (set(decoded) != {'v', 'dataset', 'start', 'end', 'currency_code', 'after', 'snapshot'}
                or decoded['v'] != 2 or decoded['dataset'] != dataset_id
                or decoded['start'] != start or decoded['end'] != end
                or decoded['currency_code'] != currency_code):
            raise ValueError
        after_date = decoded['after']
        if not isinstance(after_date, str) or _parse_analytics_date(after_date) is None:
            raise ValueError
        snapshot = decoded['snapshot']
        if (not isinstance(snapshot, dict) or set(snapshot) != {'row_count', 'updated_at'}
                or type(snapshot['row_count']) is not int or snapshot['row_count'] < 0):
            raise ValueError
        if snapshot['updated_at'] is not None:
            if not isinstance(snapshot['updated_at'], str):
                raise ValueError
            parsed_updated_at = datetime.fromisoformat(snapshot['updated_at'])
            if parsed_updated_at.utcoffset() is None:
                raise ValueError
        return after_date, snapshot
    except (ValueError, TypeError, KeyError, json.JSONDecodeError):
        raise ValueError('invalid_cursor') from None


def _parse_forecast_request(payload: object) -> tuple[date, list[int | float]]:
    """Validate the exact currency-neutral daily forecast request contract."""
    if not isinstance(payload, dict) or set(payload) != {'date', 'history'}:
        raise ValueError('invalid_prediction_request')
    date_value = payload['date']
    if not isinstance(date_value, str):
        raise ValueError('invalid_prediction_date')
    target_date = date.fromisoformat(date_value)
    if target_date.isoformat() != date_value:
        raise ValueError('date_must_use_yyyy_mm_dd')
    history = payload['history']
    if (not isinstance(history, list) or len(history) != 14 or
            any(type(value) not in (int, float) or value < 0 or
                (type(value) is float and not math.isfinite(value)) for value in history)):
        raise ValueError('history_must_contain_fourteen_finite_non_negative_numbers')
    return target_date, history


def _forecast_serving_features(history: list[int | float], target_date: date,
                               next_day_index: int) -> dict[str, int | float]:
    """Build the serving vector with the same lag contract as forecast training."""
    if (not isinstance(history, list) or len(history) != 14 or
            any(type(value) not in (int, float) or value < 0 or
                (type(value) is float and not math.isfinite(value)) for value in history) or
            not isinstance(target_date, date) or type(next_day_index) is not int or
            next_day_index < 14):
        raise ValueError('invalid_prediction_request')
    return {
        'day_index': next_day_index,
        'day_of_week': target_date.weekday(),
        'lag_7': history[7],
        'weekly_delta': history[7] - history[0],
    }


def _validate_forecast_manifest(manifest: dict) -> None:
    """Fail closed when a registered model declares an incompatible input contract."""
    expected_features = ['day_index', 'day_of_week', 'lag_7', 'weekly_delta']
    if not isinstance(manifest, dict):
        raise RuntimeError('forecast_feature_contract_mismatch')
    feature_version = manifest.get('feature_version')
    if (feature_version not in (None, 'daily-revenue-lag-v1') or
            manifest.get('features') != expected_features):
        raise RuntimeError('forecast_feature_contract_mismatch')


def _forecast_dashboard_summary(manifest: dict) -> dict:
    """Expose only validated holdout metrics and explicitly synthetic chart rows."""
    _validate_forecast_manifest(manifest)
    if (manifest.get('model_name') != 'DataForgeDailyRevenue' or
            manifest.get('promotion_status') != 'promoted'):
        raise RuntimeError('forecast_dashboard_model_not_promoted')
    version = manifest.get('model_version')
    if (isinstance(version, bool) or
            not re.fullmatch(r'[1-9][0-9]{0,18}', str(version))):
        raise RuntimeError('forecast_dashboard_model_version_invalid')
    metrics = manifest.get('metrics')
    if not isinstance(metrics, dict):
        raise RuntimeError('forecast_dashboard_metrics_invalid')
    candidate_wape = metrics.get('candidate_wape')
    baseline_wape = metrics.get('baseline_wape')
    for value in (candidate_wape, baseline_wape):
        if (isinstance(value, bool) or not isinstance(value, (int, float)) or
                not math.isfinite(value) or value < 0):
            raise RuntimeError('forecast_dashboard_metrics_invalid')
    if candidate_wape >= baseline_wape:
        raise RuntimeError('forecast_dashboard_metric_gate_invalid')
    test_rows = metrics.get('test_rows')
    if type(test_rows) is not int or test_rows < 1:
        raise RuntimeError('forecast_dashboard_metrics_invalid')

    source = manifest.get('source')
    if source not in {'csv_fixture', 'canonical_database', 'canonical_daily_rows'}:
        raise RuntimeError('forecast_dashboard_source_invalid')
    points_source = manifest.get('holdout_points_source')
    points = manifest.get('holdout_predictions', [])
    if not isinstance(points, list) or len(points) > 366:
        raise RuntimeError('forecast_dashboard_points_invalid')
    if points and (source != 'csv_fixture' or
                   points_source != 'deterministic_synthetic_fixture'):
        raise RuntimeError('forecast_dashboard_points_source_invalid')
    if points_source not in (None, 'deterministic_synthetic_fixture'):
        raise RuntimeError('forecast_dashboard_points_source_invalid')
    if points_source == 'deterministic_synthetic_fixture' and not points:
        raise RuntimeError('forecast_dashboard_points_invalid')
    if points_source == 'deterministic_synthetic_fixture' and (
            test_rows > 366 or len(points) != test_rows):
        raise RuntimeError('forecast_dashboard_points_invalid')

    normalized_points = []
    previous_date = None
    for point in points:
        if not isinstance(point, dict) or set(point) != {
                'event_date', 'actual_revenue_cents', 'forecast_revenue_cents'}:
            raise RuntimeError('forecast_dashboard_points_invalid')
        point_date = point['event_date']
        try:
            parsed_date = date.fromisoformat(point_date)
        except (TypeError, ValueError):
            raise RuntimeError('forecast_dashboard_points_invalid') from None
        if (parsed_date.isoformat() != point_date or
                (previous_date is not None and parsed_date <= previous_date)):
            raise RuntimeError('forecast_dashboard_points_invalid')
        actual = point['actual_revenue_cents']
        predicted = point['forecast_revenue_cents']
        if (type(actual) is not int or not 0 <= actual <= 2**63 - 1 or
                type(predicted) is not int or not -(2**63) <= predicted <= 2**63 - 1):
            raise RuntimeError('forecast_dashboard_points_invalid')
        normalized_points.append({
            'event_date': point_date, 'actual_revenue_cents': actual,
            'forecast_revenue_cents': predicted,
        })
        previous_date = parsed_date
    return {
        'model_name': 'DataForgeDailyRevenue', 'model_version': int(version),
        'target_metric': 'revenue_cents', 'source': source,
        'candidate_wape': candidate_wape, 'baseline_wape': baseline_wape,
        'holdout_points_source': points_source,
        'holdout_predictions': normalized_points,
    }
def _registered_forecast_version(manifest: dict):
    """Resolve a registry version only after its model/run identity matches the manifest."""
    _validate_forecast_manifest(manifest)
    version = manifest.get('model_version')
    version_text = str(version)
    run_id = manifest.get('run_id')
    if (manifest.get('model_name') != 'DataForgeDailyRevenue' or
            isinstance(version, bool) or
            not re.fullmatch(r'[1-9][0-9]{0,18}', version_text) or
            not isinstance(run_id, str) or
            not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', run_id) or
            not isinstance(manifest.get('tracking_uri'), str) or
            not manifest['tracking_uri'].strip()):
        raise RuntimeError('forecast_model_identity_invalid')
    import mlflow
    from mlflow.tracking import MlflowClient

    with _MODEL_ROLLBACK_LOCK:
        mlflow.set_tracking_uri(manifest['tracking_uri'])
        registered = MlflowClient().get_model_version(manifest['model_name'], version_text)
        if (str(registered.version) != version_text or
                registered.run_id != run_id or
                not isinstance(registered.source, str) or not registered.source):
            raise RuntimeError('forecast_model_identity_mismatch')
    return registered


def _load_verified_forecast_model(manifest: dict):
    """Load the registry artifact only after version and run identity match the manifest."""
    global _FORECAST_MODEL_CACHE
    with _MODEL_ROLLBACK_LOCK:
        registered = _registered_forecast_version(manifest)
        key = (manifest['tracking_uri'], manifest['model_name'], str(manifest['model_version']),
               manifest['run_id'], registered.source)
        if _FORECAST_MODEL_CACHE and _FORECAST_MODEL_CACHE[0] == key:
            return _FORECAST_MODEL_CACHE[1]
        import mlflow.sklearn

        model = mlflow.sklearn.load_model(registered.source)
        if not callable(getattr(model, 'predict', None)):
            raise RuntimeError('forecast_model_not_predictable')
        _FORECAST_MODEL_CACHE = (key, model)
        return model


def _load_verified_demand_model(manifest: dict):
    """Load a promoted demand model only after registry/run identity matches."""
    global _DEMAND_MODEL_CACHE
    from demand_inference import validate_demand_model_manifest

    validate_demand_model_manifest(manifest)
    manifest_path = _demand_manifest_path()
    with _model_rollback_lock(manifest_path):
        current_manifest = json.loads(manifest_path.read_text())
        validate_demand_model_manifest(current_manifest)
        if current_manifest != manifest:
            raise RuntimeError('demand_model_manifest_changed')
        import mlflow
        from mlflow.tracking import MlflowClient

        mlflow.set_tracking_uri(manifest['tracking_uri'])
        registered = MlflowClient().get_model_version(
            manifest['model_name'], str(manifest['model_version']))
        if (str(registered.version) != str(manifest['model_version']) or
                registered.run_id != manifest['run_id'] or
                not isinstance(registered.source, str) or not registered.source):
            raise RuntimeError('demand_model_identity_mismatch')
        key = (manifest['tracking_uri'], manifest['model_name'],
               str(manifest['model_version']), manifest['run_id'], registered.source)
        if _DEMAND_MODEL_CACHE and _DEMAND_MODEL_CACHE[0] == key:
            return _DEMAND_MODEL_CACHE[1]
        import mlflow.sklearn

        model = mlflow.sklearn.load_model(registered.source)
        if not callable(getattr(model, 'predict', None)):
            raise RuntimeError('demand_model_not_predictable')
        _DEMAND_MODEL_CACHE = (key, model)
        return model


def _predict_demand_units(manifest: dict, target_date: date, history: list[int]) -> float:
    from demand_inference import demand_serving_features
    import pandas as pd

    features = demand_serving_features(
        history, target_date, date.fromisoformat(manifest['first_observed_date']))
    row = pd.DataFrame([features], columns=manifest['features']).astype(float)
    predictions = _load_verified_demand_model(manifest).predict(row)
    if len(predictions) != 1:
        raise RuntimeError('demand_prediction_shape_invalid')
    raw_prediction = float(predictions[0])
    if not math.isfinite(raw_prediction):
        raise RuntimeError('demand_prediction_value_invalid')
    return max(0.0, raw_prediction)


def application(environ: dict, start_response):
    supplied_request_id = environ.get('HTTP_X_REQUEST_ID', '')
    request_id = (supplied_request_id if isinstance(supplied_request_id, str) and
                  re.fullmatch(r'[A-Za-z0-9._:-]{1,128}', supplied_request_id)
                  else str(uuid.uuid4()))
    environ['dataforge.request_id'] = request_id
    downstream_start_response = start_response

    def start_response_with_request_id(status, headers, exc_info=None):
        response_headers = [(name, value) for name, value in headers
                            if name.lower() != 'x-request-id']
        response_headers.append(('X-Request-ID', request_id))
        if exc_info is None:
            return downstream_start_response(status, response_headers)
        return downstream_start_response(status, response_headers, exc_info)

    start_response = start_response_with_request_id
    path = environ.get("PATH_INFO", "/")
    if path in {"/health", "/healthz"} and environ.get('REQUEST_METHOD') == 'GET':
        start_response("200 OK", [("Content-Type", "application/json")])
        return [b'{"status":"ok"}']
    if path == '/readyz/model' and environ.get('REQUEST_METHOD') == 'GET':
        try:
            manifest_path = _forecast_manifest_path()
            if not manifest_path.is_file():
                raise RuntimeError('model_manifest_unavailable')
            manifest = json.loads(manifest_path.read_text())
            _load_verified_forecast_model(manifest)
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"status":"not_ready"}']
        start_response('200 OK', [('Content-Type', 'application/json'),
                                  ('Cache-Control', 'no-store')])
        return [b'{"status":"ready"}']
    if path == '/readyz/demand' and environ.get('REQUEST_METHOD') == 'GET':
        try:
            manifest_path = _demand_manifest_path()
            if not manifest_path.is_file():
                raise RuntimeError('demand_model_manifest_unavailable')
            manifest = json.loads(manifest_path.read_text())
            _load_verified_demand_model(manifest)
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"status":"not_ready"}']
        start_response('200 OK', [('Content-Type', 'application/json'),
                                  ('Cache-Control', 'no-store')])
        return [b'{"status":"ready"}']
    if path == '/readyz' and environ.get('REQUEST_METHOD') == 'GET':
        ready = bool(TOKEN and DATABASE_URL)
        if ready:
            try:
                _analytics_query_timeout_ms()
            except RuntimeError:
                ready = False
        if ready:
            try:
                with psycopg2.connect(DATABASE_URL) as connection, connection.cursor() as cursor:
                    cursor.execute("""SELECT to_regclass('public.gold_daily_revenue'),
                                             to_regclass('public.data_pipeline_runs')""")
                    dependencies = cursor.fetchone()
                    ready = bool(dependencies and all(dependencies))
                    if ready:
                        cursor.execute('''SELECT event_date,currency_code,revenue_cents,
                                                 paid_bookings,cancelled_bookings,source_events,updated_at
                                          FROM public.gold_daily_revenue LIMIT 0''')
                        cursor.execute('''SELECT run_id,idempotency_key,request_hash,pipeline_name,
                                                 status,requested_by_hash,started_at,finished_at,
                                                 exit_code,failure_kind
                                          FROM public.data_pipeline_runs LIMIT 0''')
            except Exception:
                ready = False
        status = '200 OK' if ready else '503 Service Unavailable'
        body = b'{"status":"ready"}' if ready else b'{"status":"not_ready"}'
        start_response(status, [('Content-Type', 'application/json'),
                                ('Content-Length', str(len(body))), ('Cache-Control', 'no-store')])
        return [body]
    if path == '/v1/risk/score' and environ.get('REQUEST_METHOD') == 'POST':
        if not _authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'), ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        try:
            length = int(environ.get('CONTENT_LENGTH') or '0')
            if length < 1 or length > 2048:
                raise ValueError('invalid_body_size')
            payload = json.loads(environ['wsgi.input'].read(length))
            manifest_path = Path(os.environ.get('DATAFORGE_FRAUD_MODEL_MANIFEST',
                                                Path(__file__).resolve().parent / 'artifacts/fraud_model.json'))
            result = (_fraud_model_score(payload, manifest_path) if manifest_path.is_file()
                      else _fraud_risk_score(payload))
        except (ValueError, json.JSONDecodeError, UnicodeDecodeError):
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_risk_features"}']
        body = json.dumps(result).encode()
        start_response('200 OK', [('Content-Type', 'application/json'), ('Content-Length', str(len(body))), ('Cache-Control', 'no-store')])
        return [body]
    if path == '/v1/lineage' and environ.get('REQUEST_METHOD') == 'GET':
        if not _lineage_authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'), ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        query_string = environ.get('QUERY_STRING', '')
        if len(query_string) > 2048:
            start_response('400 Bad Request', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_query"}']
        try:
            params = parse_qs(query_string, keep_blank_values=True, strict_parsing=bool(query_string))
        except ValueError:
            start_response('400 Bad Request', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_query"}']
        if set(params) - {'dataset_id'}:
            start_response('400 Bad Request', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_query"}']
        dataset_ids = params.get('dataset_id', [])
        if len(dataset_ids) > 1:
            start_response('400 Bad Request', [('Content-Type', 'application/json')])
            return [b'{"error":"duplicate_query_parameter"}']
        dataset_id = dataset_ids[0] if dataset_ids else ''
        try:
            result = _dataset_lineage(dataset_id)
        except KeyError:
            start_response('404 Not Found', [('Content-Type', 'application/json')])
            return [b'{"error":"dataset_not_found"}']
        body = json.dumps(result).encode()
        start_response('200 OK', [('Content-Type', 'application/json'), ('Content-Length', str(len(body))), ('Cache-Control', 'no-store')])
        return [body]
    if path == '/v1/features/booking' and environ.get('REQUEST_METHOD') == 'GET':
        if not _authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'), ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        try:
            booking_id, as_of = _booking_feature_query_params(
                environ.get('QUERY_STRING', ''))
        except ValueError as error:
            if str(error) == 'invalid_feature_query':
                start_response('400 Bad Request', [('Content-Type', 'application/json')])
                return [b'{"error":"invalid_query"}']
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_as_of"}']
        try:
            result = _booking_feature_vector(booking_id, as_of)
        except ValueError as error:
            if str(error) not in {'invalid_booking_id', 'as_of_must_include_timezone'}:
                start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
                return [b'{"error":"feature_store_unavailable"}']
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_booking_id"}']
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"feature_store_unavailable"}']
        if result is None:
            start_response('404 Not Found', [('Content-Type', 'application/json')])
            return [b'{"error":"booking_not_found"}']
        body = json.dumps(result).encode()
        start_response('200 OK', [('Content-Type', 'application/json'), ('Content-Length', str(len(body))), ('Cache-Control', 'no-store')])
        return [body]
    if path in {"/v1/pipeline-runs", "/v1/replays"} and environ.get("REQUEST_METHOD") == "POST":
        if not _authorized(environ):
            start_response("401 Unauthorized", [("Content-Type", "application/json"), ("WWW-Authenticate", "Bearer")])
            return [b'{"error":"unauthorized"}']
        request_key = environ.get("HTTP_IDEMPOTENCY_KEY", "")
        try:
            length = int(environ.get("CONTENT_LENGTH") or "0")
            if (not isinstance(request_key, str) or
                    not re.fullmatch(r'[!-~]{1,200}', request_key) or
                    length <= 0 or length > 4096):
                raise ValueError("invalid_request")
            payload = json.loads(environ["wsgi.input"].read(length))
            if not isinstance(payload, dict):
                raise ValueError("invalid_request")
        except (ValueError, json.JSONDecodeError):
            start_response("400 Bad Request", [("Content-Type", "application/json")])
            return [b'{"error":"invalid_request"}']
        if path == '/v1/pipeline-runs' and payload.get('pipeline_name') != 'transport_revenue':
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json')])
            return [b'{"error":"unsupported_pipeline_request"}']
        if path == '/v1/replays':
            if (not isinstance(payload, dict) or payload.get('pipeline_name') != 'cdc_revenue_mart'
                    or not isinstance(payload.get('replay_window'), dict)):
                start_response("422 Unprocessable Entity", [("Content-Type", "application/json")])
                return [b'{"error":"only cdc_revenue_mart replay is supported"}']
            request_key = 'replay:' + request_key
        try:
            status, result = _pipeline_run(payload, request_key)
        except Exception:
            status, result = 503, {"error": "pipeline_run_unavailable"}
        status_text = {201: "201 Created", 200: "200 OK", 202: "202 Accepted", 409: "409 Conflict",
                       422: "422 Unprocessable Entity", 502: "502 Bad Gateway", 503: "503 Service Unavailable"}[status]
        body = json.dumps(result).encode()
        start_response(status_text, [("Content-Type", "application/json"), ("Content-Length", str(len(body))), ("Cache-Control", "no-store")])
        return [body]
    if path == "/" and environ.get("REQUEST_METHOD") == "GET":
        start_response("200 OK", [("Content-Type", "text/html; charset=utf-8"), ("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")])
        page = '''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>DataForge | Revenue & quality</title>
<style>
:root{color-scheme:light;--ink:#14241f;--muted:#63746c;--line:#dce6df;--paper:#f5f8f5;--green:#176b4b;--slate:#59758b;--lime:#d9f078;--red:#9f3b34}*{box-sizing:border-box}body{margin:0;background:var(--paper);color:var(--ink);font:15px/1.5 ui-sans-serif,system-ui,-apple-system,sans-serif}.shell{max-width:1180px;margin:auto;padding:36px 24px 64px}.top{display:flex;justify-content:space-between;gap:24px;align-items:end;margin-bottom:28px}.eyebrow{color:var(--green);font-weight:750;font-size:12px;letter-spacing:.13em;text-transform:uppercase}h1{font-size:clamp(30px,4vw,48px);line-height:1.05;letter-spacing:-.045em;margin:8px 0}p{color:var(--muted);margin:0}.filters{display:flex;flex-wrap:wrap;gap:10px;align-items:end;background:white;padding:15px;border:1px solid var(--line);border-radius:14px}.filters label{display:grid;gap:4px;color:var(--muted);font-size:12px}.filters input{border:1px solid var(--line);border-radius:8px;padding:9px 10px;color:var(--ink);background:white}.token{min-width:210px}.button{border:0;border-radius:8px;padding:10px 16px;background:var(--green);color:white;font-weight:700;cursor:pointer}.button:hover{background:#0e5038}.status{min-height:24px;margin:12px 2px 18px}.status.stale{color:var(--red);font-weight:700}.grid{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:14px}.card,.panel{background:white;border:1px solid var(--line);border-radius:14px;padding:19px}.label{color:var(--muted);font-size:13px}.value{font-size:27px;font-weight:760;letter-spacing:-.035em;margin-top:5px}.panel{margin-top:16px}.panel-head{display:flex;justify-content:space-between;align-items:baseline;gap:15px;margin-bottom:14px}h2{font-size:18px;margin:0}.chart{min-height:220px;overflow-x:auto}.chart svg{width:100%;min-width:560px;height:220px}.table-wrap{overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap}th,td{text-align:right;padding:10px 9px;border-bottom:1px solid var(--line);font-variant-numeric:tabular-nums}th:first-child,td:first-child{text-align:left}th{color:var(--muted);font-size:12px;text-transform:uppercase;letter-spacing:.04em}.empty{padding:20px;color:var(--muted);text-align:center}.foot{margin-top:20px;color:var(--muted);font-size:12px}@media(max-width:760px){.top{display:block}.filters{margin-top:18px}.grid{grid-template-columns:repeat(3,minmax(0,1fr))}.shell{padding:24px 14px 48px}}@media(max-width:420px){.grid{grid-template-columns:repeat(2,minmax(0,1fr))}.value{font-size:22px}}
</style><body><main class="shell"><header class="top"><div><div class="eyebrow">DataForge · Gold analytics</div><h1>Revenue & data quality</h1><p>Daily booking outcomes reconciled with the Gold mart.</p></div></header>
<form id="filters" class="filters"><label>From<input id="start" type="date"></label><label>To<input id="end" type="date"></label><label>Currency<select id="currency"><option>USD</option><option>EUR</option></select></label><label class="token">Access token<input id="token" type="password" autocomplete="off" required></label><button class="button" type="submit">Refresh dashboard</button></form>
<p id="status" class="status" role="status" aria-live="polite">Enter an analytics token and refresh to load Gold data.</p>
<section class="grid" aria-label="Revenue summary"><article class="card"><div class="label">Revenue</div><div id="revenue" class="value">—</div></article><article class="card"><div class="label">Paid bookings</div><div id="paid" class="value">—</div></article><article class="card"><div class="label">Cancelled bookings</div><div id="cancelled" class="value">—</div></article><article class="card"><div class="label">Rejected / quarantined</div><div id="rejects" class="value">—</div></article><article class="card"><div class="label">Revenue holdout WAPE</div><div id="forecast-wape" class="value">—</div><div id="forecast-source" class="label">No promoted model</div></article></section>
<section class="panel"><div class="panel-head"><h2>Daily revenue trend</h2><span id="range" class="label"></span></div><div id="chart" class="chart"><div class="empty">Load data to show the daily trend.</div></div></section>
<section class="panel"><div class="panel-head"><h2>Actual vs forecast · holdout</h2><span id="forecast-note" class="label">No promoted model</span></div><div id="forecast-chart" class="chart"><div class="empty">Load promoted model holdout data.</div></div></section>
<section class="panel"><div class="panel-head"><h2>Daily mart detail</h2><span class="label">Revenue is grouped and filtered by currency.</span></div><div class="table-wrap"><table><thead><tr><th>Date</th><th>Currency</th><th>Revenue (minor units)</th><th>Paid</th><th>Cancelled</th><th>Source events</th></tr></thead><tbody id="rows"><tr><td colspan="6" class="empty">No data loaded.</td></tr></tbody></table></div></section>
<section class="panel"><div class="panel-head"><h2>Portfolio marts</h2><label class="label">Dataset <select id="portfolio-dataset"><option value="sales_performance">Sales performance</option><option value="customer_analytics">Customer analytics</option><option value="demand_daily">Daily demand</option><option value="inventory_snapshot">Inventory snapshot</option></select></label></div><div class="table-wrap"><table><thead id="portfolio-head"></thead><tbody id="portfolio-rows"><tr><td class="empty">Load data to inspect a published mart.</td></tr></tbody></table></div></section>
<section class="panel"><div class="panel-head"><h2>Quality rejects</h2><span id="quality-total" class="label">Batch + CDC</span></div><div class="table-wrap"><table><thead><tr><th>Source</th><th>Reason</th><th>Records</th></tr></thead><tbody id="quality"><tr><td colspan="3" class="empty">Load data to show reject counts.</td></tr></tbody></table></div></section><footer class="foot">Dashboard values come from PostgreSQL Gold facts and persisted quality reject tables. Portfolio tables are shown only when the synthetic portfolio contract has been published. Data freshness is reported by the API.</footer></main>
<script>
const $=id=>document.getElementById(id),fmt=n=>new Intl.NumberFormat().format(Number(n||0));
function cell(row,value,tag='td'){const el=document.createElement(tag);el.textContent=String(value);row.appendChild(el);return el}
function renderTable(target,items,cols,empty){target.replaceChildren();if(!items.length){const row=document.createElement('tr');const td=cell(row,empty);td.colSpan=cols;td.className='empty';target.appendChild(row);return}for(const item of items){const row=document.createElement('tr');for(const key of Object.keys(item))cell(row,item[key]);target.appendChild(row)}}
async function loadPortfolio(){const headers={Authorization:'Bearer '+$('token').value.trim()},dataset=$('portfolio-dataset').value;try{const response=await fetch('/v1/analytics/portfolio-marts?'+new URLSearchParams({dataset,limit:'100'}),{headers});if(!response.ok)throw new Error();const result=await response.json(),items=result.rows||[],head=$('portfolio-head');head.replaceChildren();if(items.length){const row=document.createElement('tr');for(const key of Object.keys(items[0]))cell(row,key,'th');head.appendChild(row)}renderTable($('portfolio-rows'),items,items[0]?Object.keys(items[0]).length:1,items.length?'No rows in this mart.':'No published mart rows.')}catch{$('portfolio-head').replaceChildren();renderTable($('portfolio-rows'),[],1,'Portfolio marts are not published or are unavailable.')}}
function renderChart(rows){const box=$('chart');box.replaceChildren();if(!rows.length){box.innerHTML='<div class="empty">No rows in this date range.</div>';return}const width=Math.max(560,rows.length*72),height=220,pad=22,max=Math.max(1,...rows.map(x=>Number(x.revenue_cents))),step=(width-pad*2)/rows.length;const ns='http://www.w3.org/2000/svg',svg=document.createElementNS(ns,'svg');svg.setAttribute('viewBox',`0 0 ${width} ${height}`);svg.setAttribute('role','img');svg.setAttribute('aria-label','Daily revenue bar chart');rows.forEach((x,i)=>{const val=Number(x.revenue_cents),barH=Math.max(2,(height-48)*val/max),rect=document.createElementNS(ns,'rect');rect.setAttribute('x',String(pad+i*step+step*.18));rect.setAttribute('y',String(height-30-barH));rect.setAttribute('width',String(step*.64));rect.setAttribute('height',String(barH));rect.setAttribute('rx','4');rect.setAttribute('fill','#176b4b');const title=document.createElementNS(ns,'title');title.textContent=`${x.event_date}: ${fmt(val)} minor units`;rect.appendChild(title);svg.appendChild(rect);const label=document.createElementNS(ns,'text');label.setAttribute('x',String(pad+i*step+step/2));label.setAttribute('y',String(height-10));label.setAttribute('text-anchor','middle');label.setAttribute('fill','#63746c');label.setAttribute('font-size','11');label.textContent=x.event_date.slice(5);svg.appendChild(label)});box.appendChild(svg)}
function renderForecastChart(points){const box=$('forecast-chart');box.replaceChildren();if(!points.length){box.innerHTML='<div class="empty">Holdout chart is available only for the deterministic synthetic fixture.</div>';return}const width=Math.max(560,points.length*72),height=220,pad=22,max=Math.max(1,...points.flatMap(x=>[Number(x.actual_revenue_cents),Math.max(0,Number(x.forecast_revenue_cents))])),step=(width-pad*2)/points.length,ns='http://www.w3.org/2000/svg',svg=document.createElementNS(ns,'svg');svg.setAttribute('viewBox',`0 0 ${width} ${height}`);svg.setAttribute('role','img');svg.setAttribute('aria-label','Actual and forecast revenue on synthetic chronological holdout');points.forEach((point,i)=>{const group=step*.64,gap=Math.max(2,step*.06),bar=(group-gap)/2,base=height-30;for(const [index,key,color,label] of [[0,'actual_revenue_cents','#176b4b','Actual'],[1,'forecast_revenue_cents','#59758b','Forecast']]){const value=Number(point[key]),barHeight=Math.max(1,(height-48)*Math.max(0,value)/max),rect=document.createElementNS(ns,'rect');rect.setAttribute('x',String(pad+i*step+step*.18+index*(bar+gap)));rect.setAttribute('y',String(base-barHeight));rect.setAttribute('width',String(bar));rect.setAttribute('height',String(barHeight));rect.setAttribute('rx','3');rect.setAttribute('fill',color);const title=document.createElementNS(ns,'title');title.textContent=`${point.event_date} ${label}: ${fmt(value)} minor units`;rect.appendChild(title);svg.appendChild(rect)}const dateLabel=document.createElementNS(ns,'text');dateLabel.setAttribute('x',String(pad+i*step+step/2));dateLabel.setAttribute('y',String(height-10));dateLabel.setAttribute('text-anchor','middle');dateLabel.setAttribute('fill','#63746c');dateLabel.setAttribute('font-size','11');dateLabel.textContent=point.event_date.slice(5);svg.appendChild(dateLabel)});box.appendChild(svg)}
const percent=value=>`${(Number(value)*100).toFixed(1)}%`;
async function loadData(event){
event?.preventDefault();
const token=$('token').value.trim(),headers={Authorization:'Bearer '+token};
$('status').className='status';$('status').textContent='Loading Gold and quality data…';
try{
 const query=new URLSearchParams();
 if($('start').value)query.set('start',$('start').value);
 if($('end').value)query.set('end',$('end').value);
 query.set('currency_code',$('currency').value);
 query.set('limit','100');
 const loadRevenue=async()=>{
  let cursor=null,rows=[],revenue=null,initialFreshness=null,pages=0;
  do{
   if(++pages>1000)throw new Error('Result is too large; narrow the date range.');
   const pageQuery=new URLSearchParams(query);
   if(cursor)pageQuery.set('cursor',cursor);
   const response=await fetch('/v1/analytics/revenue?'+pageQuery,{headers});
   if(!response.ok){
    const failure=await response.json().catch(()=>({}));
    if(failure.restart)throw new Error('Gold changed while loading; refresh to restart pagination.');
    throw new Error(`Revenue request failed (${response.status})`);
   }
   revenue=await response.json();
   if(initialFreshness===null)initialFreshness=revenue.freshness;
   rows.push(...revenue.rows);
   cursor=revenue.page?.next_cursor||null;
  }while(cursor);
  return {...revenue,rows,freshness:initialFreshness};
 };
 const loadForecast=async()=>{try{const response=await fetch('/v1/analytics/forecast',{headers});return response.ok?await response.json():null}catch{return null}};
 const [revenue,qualityResponse,forecast]=await Promise.all([
  loadRevenue(),fetch('/v1/analytics/quality',{headers}),loadForecast()
 ]);
 if(!qualityResponse.ok)throw new Error(`Quality request failed (${qualityResponse.status})`);
 const quality=await qualityResponse.json(),rows=revenue.rows;
 const total=rows.reduce((a,x)=>a+Number(x.revenue_cents),0),paid=rows.reduce((a,x)=>a+Number(x.paid_bookings),0),cancelled=rows.reduce((a,x)=>a+Number(x.cancelled_bookings),0);
 $('revenue').textContent=fmt(total);$('paid').textContent=fmt(paid);$('cancelled').textContent=fmt(cancelled);$('rejects').textContent=fmt(quality.total_rejects);
 $('quality-total').textContent=`${fmt(quality.batch_rejects)} batch · ${fmt(quality.cdc_quarantined)} CDC`;
 $('forecast-wape').textContent=forecast?percent(forecast.candidate_wape):'—';
 $('forecast-source').textContent=forecast?`Baseline ${percent(forecast.baseline_wape)} · ${forecast.source}`:'No promoted model';
 $('forecast-note').textContent=forecast?.holdout_points_source==='deterministic_synthetic_fixture'?'Synthetic holdout · not production':forecast?'Holdout series unavailable for this source':'No promoted model';
 $('range').textContent=[$('start').value||'All dates',$('end').value||'latest',revenue.freshness.currency_code].join(' → ');
 renderChart(rows);renderForecastChart(forecast?.holdout_predictions||[]);renderTable($('rows'),rows.map(x=>({'Date':x.event_date,'Currency':x.currency_code,'Revenue':fmt(x.revenue_cents),'Paid':fmt(x.paid_bookings),'Cancelled':fmt(x.cancelled_bookings),'Source events':fmt(x.source_events)})),6,'No rows in this date range.');
 renderTable($('quality'),quality.reasons.map(x=>({'Source':x.source,'Reason':x.reason||x.reject_reasons,'Records':fmt(x.count)})),3,'No persisted quality rejects.');
 await loadPortfolio();
 const f=revenue.freshness,c=f.cdc||{};
 $('status').className='status'+(f.stale||c.state!=='available'?' stale':'');
 $('status').textContent=(f.stale?'STALE DATA · ':'Fresh data · ')+(f.latest_updated_at?`last Gold update ${f.latest_updated_at}`:'No Gold update recorded')+` · ${rows.length} ${f.currency_code} daily rows · Kafka backlog ${c.backlog_records??'unavailable'} records`;
}catch(error){$('status').className='status stale';$('status').textContent=error.message}
}
$('filters').addEventListener('submit',loadData);
$('portfolio-dataset').addEventListener('change',loadPortfolio);
</script></body></html>'''
        return [page.encode()]
    if path == '/v1/analytics/forecast' and environ.get('REQUEST_METHOD') == 'GET':
        if not _authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'),
                                                ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        manifest_path = _forecast_manifest_path()
        if not manifest_path.is_file():
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"forecast_unavailable"}']
        try:
            summary = _forecast_dashboard_summary(json.loads(manifest_path.read_text()))
            body = json.dumps(summary, allow_nan=False).encode()
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"forecast_unavailable"}']
        start_response('200 OK', [('Content-Type', 'application/json'),
                                  ('Content-Length', str(len(body))),
                                  ('Cache-Control', 'no-store')])
        return [body]
    if path == "/v1/analytics/quality" and environ.get("REQUEST_METHOD") == "GET":
        if not _authorized(environ):
            start_response("401 Unauthorized", [("Content-Type", "application/json"), ("WWW-Authenticate", "Bearer")])
            return [b'{"error":"unauthorized"}']
        try:
            body = json.dumps(_quality_summary()).encode()
        except Exception:
            start_response("503 Service Unavailable", [("Content-Type", "application/json")])
            return [b'{"error":"analytics_unavailable"}']
        start_response("200 OK", [("Content-Type", "application/json"), ("Content-Length", str(len(body))), ("Cache-Control", "no-store")])
        return [body]
    if path == '/v1/analytics/portfolio-marts' and environ.get('REQUEST_METHOD') == 'GET':
        if not _authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'),
                                                ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        try:
            dataset, limit = _portfolio_mart_query_params(environ.get('QUERY_STRING', ''))
            rows = _portfolio_mart_rows(dataset, limit)
            body = json.dumps({'dataset': dataset, 'rows': rows,
                               'contract_version': 'portfolio-star-v2'},
                              default=str, allow_nan=False).encode()
        except ValueError as error:
            if str(error) == 'unknown_portfolio_dataset':
                start_response('404 Not Found', [('Content-Type', 'application/json')])
                return [b'{"error":"dataset_not_found"}']
            start_response('400 Bad Request', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_query"}']
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"portfolio_marts_unavailable"}']
        start_response('200 OK', [('Content-Type', 'application/json'),
                                  ('Content-Length', str(len(body))),
                                  ('Cache-Control', 'no-store')])
        return [body]
    if path == '/v1/models/drift' and environ.get('REQUEST_METHOD') == 'GET':
        if not _authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'), ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        manifest_path = _forecast_manifest_path()
        if not manifest_path.is_file():
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"model_unavailable"}']
        try:
            summary = _forecast_drift_summary(json.loads(manifest_path.read_text()))
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"drift_monitor_unavailable"}']
        body = json.dumps(summary).encode()
        start_response('200 OK', [('Content-Type', 'application/json'), ('Content-Length', str(len(body))), ('Cache-Control', 'no-store')])
        return [body]
    promote_match = re.fullmatch(r'/v1/models/([A-Za-z0-9_-]+)/promote', path)
    if promote_match and environ.get('REQUEST_METHOD') == 'POST':
        reviewer_config = os.getenv('DATAFORGE_MODEL_REVIEWER_TOKENS')
        if reviewer_config is not None:
            approved_by = _model_reviewer_identity(environ, reviewer_config)
            if approved_by is None:
                start_response('401 Unauthorized', [('Content-Type', 'application/json'),
                                                     ('WWW-Authenticate', 'Bearer')])
                return [b'{"error":"unauthorized"}']
        else:
            if not _model_admin_authorized(environ):
                start_response('401 Unauthorized', [('Content-Type', 'application/json'),
                                                     ('WWW-Authenticate', 'Bearer')])
                return [b'{"error":"unauthorized"}']
            approved_by = os.getenv('DATAFORGE_MODEL_ADMIN_IDENTITY', '').strip()
            if not approved_by or len(approved_by) > 120 or any(
                    unicodedata.category(char) == 'Cc' for char in approved_by):
                start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
                return [b'{"error":"promotion_unavailable"}']
        from retraining import PromotionCommitError, promote_candidate
        try:
            length = int(environ.get('CONTENT_LENGTH') or '0')
            if length <= 0 or length > 2048:
                raise ValueError('invalid_promotion_request')
            payload = json.loads(environ['wsgi.input'].read(length))
            if (not isinstance(payload, dict) or
                    set(payload) != {'run_id', 'expected_current_alias', 'acceptance_report_ref'}):
                raise ValueError('invalid_promotion_request')
            run_id = payload['run_id']
            expected_alias = payload['expected_current_alias']
            report_ref = payload['acceptance_report_ref']
            if (not isinstance(run_id, str) or
                    not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', run_id) or
                    (expected_alias is not None and
                     (not isinstance(expected_alias, str) or not expected_alias.isascii() or
                      not expected_alias.isdecimal() or
                      not 1 <= int(expected_alias) <= 2**63 - 1)) or
                    not isinstance(report_ref, str) or
                    not re.fullmatch(r'sha256:[0-9a-f]{64}', report_ref)):
                raise ValueError('invalid_promotion_request')
            candidate = _promotion_candidate_for_run(promote_match.group(1), run_id)
            if candidate is None:
                start_response('404 Not Found', [('Content-Type', 'application/json')])
                return [b'{"error":"candidate_not_found"}']
            candidate_path, actual_report_ref = candidate
            if not hmac.compare_digest(report_ref, actual_report_ref):
                start_response('409 Conflict', [('Content-Type', 'application/json')])
                return [b'{"error":"acceptance_report_mismatch"}']
            result = promote_candidate(
                candidate_path, approved_by,
                expected_current_alias=expected_alias,
                acceptance_report_ref=report_ref)
        except ValueError as error:
            if str(error) == 'acceptance_report_mismatch':
                start_response('409 Conflict', [('Content-Type', 'application/json')])
                return [b'{"error":"acceptance_report_mismatch"}']
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_promotion_request"}']
        except PromotionCommitError as error:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            body = {'error': str(error), 'status': error.outcome}
            if error.compensation_failures:
                body['compensation_failures'] = list(error.compensation_failures)
            return [json.dumps(body).encode()]
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"promotion_unavailable"}']
        if result.get('status') == 'alias_revision_conflict':
            start_response('409 Conflict', [('Content-Type', 'application/json')])
        elif result.get('status') == 'blocked_metric_gate':
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json')])
        elif result.get('status') != 'promoted':
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"promotion_unavailable"}']
        else:
            start_response('200 OK', [('Content-Type', 'application/json'),
                                      ('Cache-Control', 'no-store')])
        return [json.dumps(result).encode()]
    rollback_match = re.fullmatch(r'/v1/models/([A-Za-z0-9_-]+)/rollback', path)
    if rollback_match and environ.get('REQUEST_METHOD') == 'POST':
        model_admin_token = os.getenv('DATAFORGE_MODEL_ADMIN_TOKEN', TOKEN)
        supplied = environ.get('HTTP_AUTHORIZATION', '')
        if not model_admin_token or not hmac.compare_digest(supplied, f'Bearer {model_admin_token}'):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'), ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        try:
            length = int(environ.get('CONTENT_LENGTH') or '0')
            if length <= 0 or length > 1024:
                raise ValueError('invalid_body_size')
            payload = json.loads(environ['wsgi.input'].read(length))
            if not isinstance(payload, dict) or set(payload) != {'target_version', 'expected_current_version'}:
                raise ValueError('invalid_rollback_request')
            expected = payload['expected_current_version']
            if type(expected) is not int or expected < 1:
                raise ValueError('invalid_rollback_request')
            audit = _rollback_forecast_model(rollback_match.group(1), payload['target_version'], expected)
        except ValueError:
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json')])
            return [b'{"error":"invalid_rollback_request"}']
        except ModelRollbackCommitError as error:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            if error.outcome == 'unknown':
                body = json.dumps({'error': str(error), 'status': 'unknown',
                                   'compensation_failures': list(error.compensation_failures)}).encode()
                return [body]
            return [b'{"error":"rollback_unavailable"}']
        except RuntimeError:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"rollback_unavailable"}']
        body = json.dumps(audit).encode()
        start_response('200 OK', [('Content-Type', 'application/json'), ('Content-Length', str(len(body))), ('Cache-Control', 'no-store')])
        return [body]
    if path == '/v1/predict/demand/gold' and environ.get('REQUEST_METHOD') == 'POST':
        if not _authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'),
                                                ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        try:
            length = int(environ.get('CONTENT_LENGTH') or '0')
            if length <= 0 or length > 128:
                raise ValueError('invalid_body_size')
            payload = json.loads(environ['wsgi.input'].read(length))
            if (not isinstance(payload, dict) or set(payload) != {'product_key'} or
                    type(payload['product_key']) is not int or
                    not 1 <= payload['product_key'] <= 2147483647):
                raise ValueError('invalid_product_key')
            product_key = payload['product_key']
        except (ValueError, TypeError, json.JSONDecodeError, UnicodeDecodeError):
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"invalid_demand_prediction_request"}']
        try:
            from demand_inference import parse_gold_demand_rows, validate_demand_model_manifest
            manifest = json.loads(_demand_manifest_path().read_text())
            validate_demand_model_manifest(manifest)
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"demand_model_unavailable"}']
        if product_key != manifest['product_key']:
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"demand_product_does_not_match_model"}']
        try:
            target_date, history_start, history_end, history = parse_gold_demand_rows(
                _demand_gold_rows(product_key),
                date.fromisoformat(manifest['last_observed_date']))
            if history_start < date.fromisoformat(manifest['first_observed_date']):
                raise ValueError('demand_gold_history_outside_model')
            prediction = _predict_demand_units(manifest, target_date, history)
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"demand_gold_prediction_unavailable"}']
        body = json.dumps({
            'prediction_units': prediction, 'product_key': product_key,
            'target_date': target_date.isoformat(),
            'history_end_date': history_end.isoformat(), 'data_source': 'gold',
            'model_name': manifest['model_name'], 'model_version': manifest['model_version'],
            'feature_version': manifest['feature_version'], 'run_id': manifest['run_id'],
            'target_definition': manifest['target_definition'],
        }, allow_nan=False).encode()
        start_response('200 OK', [('Content-Type', 'application/json'),
                                  ('Content-Length', str(len(body))), ('Cache-Control', 'no-store')])
        return [body]
    if path == '/v1/predict/demand' and environ.get('REQUEST_METHOD') == 'POST':
        if not _authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'),
                                                ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        try:
            length = int(environ.get('CONTENT_LENGTH') or '0')
            if length <= 0 or length > 4096:
                raise ValueError('invalid_body_size')
            payload = json.loads(environ['wsgi.input'].read(length))
            from demand_inference import parse_demand_prediction_request
            product_key, target_date, history_start_date, history_end_date, history = \
                parse_demand_prediction_request(payload)
        except (ValueError, TypeError, json.JSONDecodeError, UnicodeDecodeError):
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"invalid_demand_prediction_request"}']
        manifest_path = _demand_manifest_path()
        if not manifest_path.is_file():
            start_response('503 Service Unavailable', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"demand_model_unavailable"}']
        try:
            manifest = json.loads(manifest_path.read_text())
            from demand_inference import validate_demand_model_manifest
            validate_demand_model_manifest(manifest)
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"demand_model_unavailable"}']
        if (product_key != manifest['product_key'] or
                history_start_date < date.fromisoformat(manifest['first_observed_date']) or
                history_end_date < date.fromisoformat(manifest['last_observed_date'])):
            start_response('422 Unprocessable Entity', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"demand_history_does_not_match_model"}']
        try:
            prediction = _predict_demand_units(manifest, target_date, history)
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json'),
                                                        ('Cache-Control', 'no-store')])
            return [b'{"error":"demand_model_unavailable"}']
        body = json.dumps({
            'prediction_units': prediction, 'product_key': product_key,
            'target_date': target_date.isoformat(), 'model_name': manifest['model_name'],
            'model_version': manifest['model_version'],
            'feature_version': manifest['feature_version'], 'run_id': manifest['run_id'],
            'target_definition': manifest['target_definition'],
        }, allow_nan=False).encode()
        start_response('200 OK', [('Content-Type', 'application/json'),
                                  ('Content-Length', str(len(body))),
                                  ('Cache-Control', 'no-store')])
        return [body]
    if path == "/v1/predict" and environ.get("REQUEST_METHOD") == "POST":
        if not _authorized(environ):
            start_response("401 Unauthorized", [("Content-Type", "application/json"), ("WWW-Authenticate", "Bearer")])
            return [b'{"error":"unauthorized"}']
        try:
            length = int(environ.get("CONTENT_LENGTH") or "0")
            if length <= 0 or length > 4096:
                raise ValueError("invalid_body_size")
            payload = json.loads(environ["wsgi.input"].read(length))
            target_date, history = _parse_forecast_request(payload)
            manifest_path = _forecast_manifest_path()
            if not manifest_path.is_file():
                start_response("503 Service Unavailable", [("Content-Type", "application/json")])
                return [b'{"error":"model_unavailable"}']
            manifest = json.loads(manifest_path.read_text())
            expected_date = date.fromisoformat(manifest["last_observed_date"]).fromordinal(date.fromisoformat(manifest["last_observed_date"]).toordinal() + 1)
            if target_date != expected_date:
                raise ValueError("date_must_be_day_after_training_history")
            model = _load_verified_forecast_model(manifest)
            import pandas as pd
            row = pd.DataFrame([_forecast_serving_features(
                history, target_date, manifest["next_day_index"]
            )], columns=manifest["features"])
            prediction = float(model.predict(row)[0])
            _record_forecast_observation([float(value) for value in history], str(manifest['model_version']), target_date.isoformat())
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            start_response("422 Unprocessable Entity", [("Content-Type", "application/json")])
            return [b'{"error":"invalid_prediction_request"}']
        except Exception:
            start_response("503 Service Unavailable", [("Content-Type", "application/json")])
            return [b'{"error":"model_unavailable"}']
        body = json.dumps({"prediction_cents": round(prediction), "model_name": manifest["model_name"], "model_version": manifest["model_version"], "feature_version": manifest.get("feature_version"), "run_id": manifest["run_id"], "target_date": target_date.isoformat()}).encode()
        start_response("200 OK", [("Content-Type", "application/json"), ("Content-Length", str(len(body))), ("Cache-Control", "no-store")])
        return [body]
    if path == '/v1/analytics/freshness' and environ.get('REQUEST_METHOD') == 'GET':
        if not _authorized(environ):
            start_response('401 Unauthorized', [('Content-Type', 'application/json'), ('WWW-Authenticate', 'Bearer')])
            return [b'{"error":"unauthorized"}']
        try:
            query_string = environ.get('QUERY_STRING', '')
            if len(query_string.encode('utf-8')) > 2048:
                raise ValueError('analytics_query_too_large')
            params = parse_qs(query_string, keep_blank_values=True)
            if set(params) - {'dataset', 'currency_code'}:
                raise ValueError('unknown_analytics_parameter')
            if any(len(params.get(key, [])) > 1 for key in ('dataset', 'currency_code')):
                raise ValueError('duplicate_analytics_parameter')
            dataset_id = params.get('dataset', ['gold_daily_revenue'])[0]
            if dataset_id != 'gold_daily_revenue':
                start_response('404 Not Found', [('Content-Type', 'application/json')])
                return [b'{"error":"dataset_not_found"}']
            currency_code = (params.get('currency_code', ['USD'])[0] or '').upper()
            if currency_code not in SUPPORTED_CURRENCIES:
                raise ValueError('unsupported_currency')
            _, freshness, _ = _query(None, None, currency_code, limit=1)
        except ValueError as error:
            start_response('400 Bad Request', [('Content-Type', 'application/json')])
            if str(error) == 'unsupported_currency':
                return [b'{"error":"unsupported_currency"}']
            if str(error) in {'unknown_analytics_parameter', 'analytics_query_too_large'}:
                return [b'{"error":"invalid_query"}']
            return [b'{"error":"duplicate_query_parameter"}']
        except Exception:
            start_response('503 Service Unavailable', [('Content-Type', 'application/json')])
            return [b'{"error":"analytics_unavailable"}']
        watermark = freshness.get('latest_updated_at')
        result = {'dataset': dataset_id, 'currency': currency_code,
                  'watermark': watermark, 'lag_seconds': freshness['lag_seconds'],
                  'stale': freshness['stale'],
                  'watermark_status': freshness['watermark_status'], 'cdc': freshness['cdc']}
        body = json.dumps(result).encode()
        start_response('200 OK', [('Content-Type', 'application/json'),
                                  ('Content-Length', str(len(body))), ('Cache-Control', 'no-store')])
        return [body]
    if path != "/v1/analytics/revenue" or environ.get("REQUEST_METHOD") != "GET":
        start_response("404 Not Found", [("Content-Type", "application/json")])
        return [b'{"error":"not_found"}']
    if not _authorized(environ):
        start_response("401 Unauthorized", [("Content-Type", "application/json"), ("WWW-Authenticate", "Bearer")])
        return [b'{"error":"unauthorized"}']
    try:
        start, end, currency_code, dataset_id, limit, cursor = _analytics_query_params(
            environ.get("QUERY_STRING", ""))
        start_date, end_date = _parse_analytics_date(start), _parse_analytics_date(end)
        if start_date and end_date and start_date > end_date:
            raise ValueError("start must be on or before end")
        after_date, expected_snapshot = (_decode_analytics_cursor(
            cursor, dataset_id=dataset_id, start=start, end=end, currency_code=currency_code)
            if cursor else (None, None))
        rows, freshness, page = _query(
            start, end, currency_code, limit, after_date, expected_snapshot)
    except ValueError as error:
        if str(error) == 'unknown_analytics_dataset':
            start_response("404 Not Found", [("Content-Type", "application/json")])
            return [b'{"error":"dataset_not_found"}']
        if str(error) == 'analytics_snapshot_changed':
            start_response("409 Conflict", [("Content-Type", "application/json")])
            return [b'{"error":"analytics_snapshot_changed","restart":true}']
        start_response("400 Bad Request", [("Content-Type", "application/json")])
        if str(error) == 'unsupported_currency':
            return [b'{"error":"unsupported_currency"}']
        if str(error) == 'duplicate_analytics_parameter':
            return [b'{"error":"duplicate_query_parameter"}']
        if str(error) in {'unknown_analytics_parameter', 'analytics_query_too_large'}:
            return [b'{"error":"invalid_query"}']
        if str(error) == 'invalid_analytics_limit':
            return [b'{"error":"invalid_limit"}']
        if str(error) == 'invalid_cursor':
            return [b'{"error":"invalid_cursor"}']
        return [b'{"error":"invalid_date"}']
    except Exception:
        start_response("503 Service Unavailable", [("Content-Type", "application/json")])
        return [b'{"error":"analytics_unavailable"}']
    body = json.dumps({"rows": rows, "freshness": freshness, "page": page,
                       "as_of": freshness.get('latest_updated_at'),
                       "currency": currency_code}, default=str).encode()
    start_response("200 OK", [("Content-Type", "application/json"), ("Content-Length", str(len(body))), ("Cache-Control", "no-store")])
    return [body]


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit("Set DATAFORGE_ANALYTICS_TOKEN to a non-empty secret")
    host = os.environ.get("DATAFORGE_BIND_HOST", "127.0.0.1")
    port = int(os.environ.get("DATAFORGE_PORT", "6790"))
    with make_server(host, port, application) as server:
        print(f"DataForge analytics listening on http://{host}:{port}")
        server.serve_forever()
