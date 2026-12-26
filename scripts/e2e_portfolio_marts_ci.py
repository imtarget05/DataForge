"""Run the synthetic portfolio Mage graph against the CI-only PostgreSQL DB."""
from __future__ import annotations

import os
import json
import csv
import subprocess
import tempfile
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import psycopg2

from scripts.gold_ci_isolation import validated_ci_database_url


ROOT = Path(__file__).resolve().parents[1]
SCHEMA = 'dataforge_portfolio'


def _snapshot(url: str) -> tuple[int, tuple, int, int, int]:
    with closing(psycopg2.connect(url)) as connection, connection.cursor() as cursor:
        cursor.execute(f'SELECT count(*) FROM {SCHEMA}.batch_runs')
        batches = cursor.fetchone()[0]
        cursor.execute(f'SELECT count(*), sum(revenue_cents) FROM {SCHEMA}.current_mart_sales_performance')
        sales = cursor.fetchone()
        cursor.execute(f'SELECT count(*) FROM {SCHEMA}.current_fact_sales_order_line')
        facts = cursor.fetchone()[0]
        cursor.execute(f'SELECT count(*) FROM {SCHEMA}.current_mart_demand_daily')
        demand = cursor.fetchone()[0]
        cursor.execute(f'SELECT count(*) FROM {SCHEMA}.current_mart_inventory_snapshot')
        inventory = cursor.fetchone()[0]
    return batches, sales, facts, demand, inventory


def _verify_authenticated_api(url: str) -> None:
    """Exercise the WSGI route against the same published PostgreSQL snapshot."""
    import analytics_server

    def request(dataset: str, token: str) -> tuple[str, dict]:
        responses: list[str] = []
        environ = {
            'PATH_INFO': '/v1/analytics/portfolio-marts',
            'REQUEST_METHOD': 'GET',
            'QUERY_STRING': f'dataset={dataset}&limit=100',
            'HTTP_AUTHORIZATION': f'Bearer {token}',
        }
        body = b''.join(analytics_server.application(
            environ, lambda status, _headers: responses.append(status)))
        return responses[0], json.loads(body)

    with patch.object(analytics_server, 'DATABASE_URL', url), \
            patch.object(analytics_server, 'TOKEN', 'synthetic-ci-token'):
        denied, _ = request('sales_performance', 'wrong-token')
        if denied != '401 Unauthorized':
            raise AssertionError(f'portfolio_api_auth_bypass: {denied}')
        for dataset, expected_rows in (
                ('sales_performance', 6), ('customer_analytics', 4),
                ('demand_daily', 22), ('inventory_snapshot', 4)):
            status, payload = request(dataset, 'synthetic-ci-token')
            if (status != '200 OK' or payload.get('dataset') != dataset or
                    payload.get('contract_version') != 'portfolio-star-v2' or
                    len(payload.get('rows', [])) != expected_rows):
                raise AssertionError(f'portfolio_api_snapshot_mismatch: {dataset}: {status}: {payload}')
        rejected, _ = request('not_a_mart', 'synthetic-ci-token')
        if rejected != '404 Not Found':
            raise AssertionError(f'portfolio_api_untrusted_dataset: {rejected}')


def _verify_reconciliation_sql(url: str) -> None:
    """Execute the dbt singular-test SQL against published PostgreSQL views."""
    names = (
        'portfolio_sales_reconciles_to_fact.sql',
        'portfolio_customer_reconciles_to_fact.sql',
        'portfolio_demand_reconciles_to_sales.sql',
    )
    with closing(psycopg2.connect(url)) as connection, connection, connection.cursor() as cursor:
        cursor.execute('SET TRANSACTION READ ONLY')
        for name in names:
            sql = (ROOT / 'dbt' / 'tests' / name).read_text()
            for table in (
                    'current_dim_date', 'current_fact_sales_order_line', 'current_mart_sales_performance',
                    'current_mart_customer_analytics', 'current_mart_demand_daily'):
                sql = sql.replace("{{ source('portfolio', '" + table + "') }}",
                                  f'{SCHEMA}.{table}')
            if '{{' in sql or '}}' in sql:
                raise AssertionError(f'portfolio_dbt_unresolved_source: {name}')
            cursor.execute(sql)
            if cursor.fetchone() is not None:
                raise AssertionError(f'portfolio_dbt_reconciliation_failed: {name}')


def main() -> int:
    url = validated_ci_database_url(os.environ)
    with closing(psycopg2.connect(url)) as connection, connection.cursor() as cursor:
        cursor.execute('SELECT to_regnamespace(%s)', (SCHEMA,))
        if cursor.fetchone()[0] is not None:
            raise RuntimeError('portfolio_ci_schema_not_empty')
    try:
        with tempfile.TemporaryDirectory(prefix='dataforge-portfolio-mage-') as home:
            environment = dict(os.environ, HOME=home, DATAFORGE_DATABASE_URL=url,
                               MAGE_DISABLE_TRACKING='1')
            environment['PYTHONPATH'] = str(ROOT)
            for attempt in (1, 2, 3):
                if attempt == 3:
                    # A changed discount creates a second immutable batch. The
                    # current views and reconciliation SQL must ignore v1 rows.
                    replacement = Path(home) / 'changed_order_lines.csv'
                    with (ROOT / 'fixtures/portfolio_order_lines.csv').open(newline='') as source:
                        reader = csv.DictReader(source)
                        fieldnames = reader.fieldnames
                        records = list(reader)
                    if fieldnames is None or records[0]['discount_cents'] != '100':
                        raise AssertionError('portfolio_fixture_contract_changed')
                    records[0]['discount_cents'] = '50'
                    with replacement.open('w', newline='') as target:
                        writer = csv.DictWriter(target, fieldnames=fieldnames)
                        writer.writeheader()
                        writer.writerows(records)
                    environment['DATAFORGE_PORTFOLIO_ORDER_LINES_PATH'] = str(replacement)
                completed = subprocess.run(
                    ['mage', 'run', '.', 'portfolio_marts', '--test'], cwd=ROOT,
                    env=environment, capture_output=True, text=True, timeout=180,
                )
                if completed.returncode:
                    raise RuntimeError(f'portfolio_mage_run_{attempt}_failed: '
                                       + (completed.stdout + completed.stderr)[-2000:])
                expected = ((1, (6, 3350), 6, 22, 4) if attempt < 3
                            else (2, (6, 3400), 6, 22, 4))
                actual = _snapshot(url)
                if actual != expected:
                    raise AssertionError(f'portfolio_mart_snapshot_mismatch: {actual!r}')
                _verify_authenticated_api(url)
                _verify_reconciliation_sql(url)
        print('PASS portfolio Mage CLI replay, version change, authenticated API and reconciliation SQL')
        return 0
    finally:
        with closing(psycopg2.connect(url)) as connection, connection, connection.cursor() as cursor:
            cursor.execute(f'DROP SCHEMA IF EXISTS {SCHEMA} CASCADE')


if __name__ == '__main__':
    raise SystemExit(main())
