import io
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from analytics_server import (
    _dataset_lineage,
    _execute_with_column_lineage,
    _record_runtime_column_access,
    _record_runtime_column_accesses,
    _runtime_column_lineage_for,
    application,
)


class DbtManifestLineageTests(unittest.TestCase):
    @contextmanager
    def isolated_runtime_lineage(self, runtime):
        with tempfile.TemporaryDirectory() as directory, \
                patch('analytics_server._RUNTIME_COLUMN_LINEAGE', runtime), \
                patch('analytics_server._monitoring_db',
                      return_value=Path(directory) / 'monitoring.sqlite3'):
            yield Path(directory) / 'monitoring.sqlite3'

    def test_lineage_route_rejects_unknown_malformed_and_oversized_query(self):
        for query_string in ('unexpected=1', 'dataset_id=gold_daily_revenue&',
                             'x=' + 'a' * 2048):
            with self.subTest(query_string=query_string[:32]), \
                    patch('analytics_server.TOKEN', 'lineage-test-token'):
                statuses = []

                def start_response(status, _headers, status_list=statuses):
                    status_list.append(status)

                environ = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/lineage',
                           'QUERY_STRING': query_string, 'wsgi.input': io.BytesIO(b''),
                           'CONTENT_LENGTH': '0',
                           'HTTP_AUTHORIZATION': 'Bearer lineage-test-token'}
                body = b''.join(application(environ, start_response))
            self.assertEqual(statuses, ['400 Bad Request'])
            self.assertEqual(json.loads(body), {'error': 'invalid_query'})

    def test_declared_feature_history_lineage_uses_versioned_cdc_source(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH':
                                        str(Path(directory) / 'missing-manifest.json')}), \
                self.isolated_runtime_lineage({}):
            history = _dataset_lineage('canonical_booking_event_versions')
            features = _dataset_lineage('booking_feature_store')
        self.assertEqual(history['depends_on'], ['raw_cdc_events'])
        self.assertEqual(history['grain'], 'event_id,source_position')
        self.assertEqual(features['depends_on'], ['canonical_booking_event_versions'])

    def test_runtime_only_lineage_marks_column_classification_unspecified(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH':
                                        str(Path(directory) / 'missing-manifest.json')}), \
                self.isolated_runtime_lineage({}):
            _record_runtime_column_access(
                'gold_daily_revenue', 'booking_facts', 'revenue_cents')
            result = _dataset_lineage('gold_daily_revenue')
        self.assertTrue(result['runtime_column_level_lineage'])
        self.assertEqual(result['column_classification'], {'revenue_cents': 'unspecified'})

    def test_runtime_lineage_retention_is_bounded_per_dataset_and_globally(self):
        runtime = {}
        with self.isolated_runtime_lineage(runtime), \
                patch('analytics_server._MAX_RUNTIME_LINEAGE_DATASETS', 2), \
                patch('analytics_server._MAX_RUNTIME_LINEAGE_OBSERVATIONS_PER_DATASET', 2):
            _record_runtime_column_access('dataset-a', 'table-a', 'column-1')
            _record_runtime_column_access('dataset-a', 'table-a', 'column-2')
            _record_runtime_column_access('dataset-a', 'table-a', 'column-3')
            self.assertEqual([row['column'] for row in runtime['dataset-a']],
                             ['column-2', 'column-3'])
            _record_runtime_column_access('dataset-b', 'table-b', 'column')
            _record_runtime_column_access('dataset-c', 'table-c', 'column')
            self.assertEqual(set(runtime), {'dataset-b', 'dataset-c'})
            runtime.clear()
            self.assertEqual(_runtime_column_lineage_for('dataset-a'), [])
            self.assertEqual(_runtime_column_lineage_for('dataset-b'), [
                {'column': 'column', 'depends_on': [
                    {'dataset_id': 'table-b', 'column': 'column'}]},
            ])

    def test_runtime_lineage_records_columns_only_after_success_without_sql_text(self):
        class Cursor:
            def execute(self, sql, params):
                self.sql, self.params = sql, params
                return 'executed'

        runtime = {}
        cursor = Cursor()
        query = 'select amount_cents from booking_facts where booking_id = %s'
        with self.isolated_runtime_lineage(runtime):
            result = _execute_with_column_lineage(cursor, query, ('synthetic-id',),
                                                  dataset_id='daily_revenue')
            persisted_expected = [
                {'column': 'amount_cents', 'depends_on': [
                    {'dataset_id': 'booking_facts', 'column': 'amount_cents'}]},
            ]
            observed = list(runtime['daily_revenue'])
            runtime.clear()  # simulate a process restart while retaining SQLite
            persisted = _runtime_column_lineage_for('daily_revenue')
        self.assertEqual(result, 'executed')
        self.assertEqual(cursor.params, ('synthetic-id',))
        self.assertTrue(all('query' not in access for access in observed))
        self.assertEqual(persisted, persisted_expected)

    def test_runtime_lineage_tracks_expression_sources_but_never_literal_outputs(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        query = ("SELECT COALESCE(f.amount_cents, 987654321) AS normalized_amount, "
                 "'synthetic-secret-marker' AS label FROM booking_facts AS f")
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(Cursor(), query, dataset_id='report')
            raw_records = list(runtime.get('report', []))
            visible = _runtime_column_lineage_for('report')
        self.assertEqual(visible, [{
            'column': 'normalized_amount',
            'depends_on': [{'dataset_id': 'booking_facts', 'column': 'amount_cents'}],
        }])
        self.assertNotIn('987654321', repr(raw_records))
        self.assertNotIn('synthetic-secret-marker', repr(raw_records))

    def test_runtime_output_alias_lineage_persists_across_process_cache_reset(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(
                Cursor(), 'SELECT f.amount_cents AS revenue FROM booking_facts f',
                dataset_id='daily_revenue')
            expected = [{'column': 'revenue', 'depends_on': [
                {'dataset_id': 'booking_facts', 'column': 'amount_cents'}]}]
            self.assertEqual(_runtime_column_lineage_for('daily_revenue'), expected)
            runtime.clear()
            self.assertEqual(_runtime_column_lineage_for('daily_revenue'), expected)

    def test_runtime_lineage_migrates_legacy_sqlite_table_without_losing_rows(self):
        runtime = {}
        with self.isolated_runtime_lineage(runtime) as database_path:
            with sqlite3.connect(database_path) as db:
                db.execute('''CREATE TABLE runtime_column_accesses(
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dataset_id TEXT NOT NULL,
                    table_name TEXT NOT NULL,
                    column_name TEXT NOT NULL,
                    recorded_at TEXT NOT NULL)''')
                db.execute('''INSERT INTO runtime_column_accesses
                    (dataset_id,table_name,column_name,recorded_at)
                    VALUES(?,?,?,?)''', ('daily_revenue', 'booking_facts', 'amount_cents',
                                          '2026-12-22T00:00:00+00:00'))
            _record_runtime_column_accesses(
                'daily_revenue', [('revenue', 'booking_facts', 'amount_cents')])
            runtime.clear()
            lineage = _runtime_column_lineage_for('daily_revenue')
        self.assertEqual(lineage, [
            {'column': 'revenue', 'depends_on': [
                {'dataset_id': 'booking_facts', 'column': 'amount_cents'}]},
            {'column': 'amount_cents', 'depends_on': [
                {'dataset_id': 'booking_facts', 'column': 'amount_cents'}]},
        ])

    def test_runtime_lineage_deduplicates_dependencies_from_cache_and_sqlite(self):
        runtime = {}
        expected = [{
            'column': 'amount_cents',
            'depends_on': [{
                'dataset_id': 'booking_facts',
                'column': 'amount_cents',
            }],
        }]
        with self.isolated_runtime_lineage(runtime):
            _record_runtime_column_access(
                'daily_revenue', 'booking_facts', 'amount_cents')
            _record_runtime_column_access(
                'daily_revenue', 'booking_facts', 'amount_cents')
            # Both in-memory and SQLite contain the same two observations.
            self.assertEqual(_runtime_column_lineage_for('daily_revenue'), expected)

    def test_runtime_lineage_resolves_alias_and_single_table_columns(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        cases = (
            ('select f.amount_cents from booking_facts f', 'booking_facts'),
            ('select amount_cents from booking_facts', 'booking_facts'),
            ('select f.amount_cents from analytics.booking_facts f',
             'analytics.booking_facts'),
            ('select amount_cents from booking_facts f join dimensions d on f.id=d.id', None),
        )
        for query, expected_table in cases:
            with self.subTest(query=query):
                runtime = {}
                with self.isolated_runtime_lineage(runtime):
                    _execute_with_column_lineage(Cursor(), query, dataset_id='report')
                source_tables = {row['table'] for row in runtime.get('report', [])
                                 if row['column'] == 'amount_cents'}
                self.assertEqual(source_tables, {expected_table} if expected_table else set())

    def test_runtime_lineage_preserves_quoted_postgres_identifier_case(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        query = 'SELECT "F"."Amount" FROM "Warehouse"."Facts" AS "F"'
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(Cursor(), query, dataset_id='report')
            lineage = _runtime_column_lineage_for('report')
        self.assertEqual(lineage, [{
            'column': 'Amount',
            'depends_on': [{'dataset_id': 'Warehouse.Facts', 'column': 'Amount'}],
        }])

    def test_runtime_lineage_keeps_qualified_join_columns_and_omits_ambiguous_ones(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        query = '''SELECT b.amount_cents, p.state, booking_id
                     FROM booking_facts AS b JOIN payment_events AS p
                       ON b.event_id=p.event_id'''
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(Cursor(), query, dataset_id='daily_revenue')
            lineage = _runtime_column_lineage_for('daily_revenue')
        self.assertEqual(lineage, [
            {'column': 'amount_cents', 'depends_on': [
                {'dataset_id': 'booking_facts', 'column': 'amount_cents'}]},
            {'column': 'state', 'depends_on': [
                {'dataset_id': 'payment_events', 'column': 'state'}]},
        ])

    def test_runtime_lineage_does_not_report_cte_aliases_as_physical_sources(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        query = '''WITH daily AS (
                       SELECT SUM(b.amount_cents) AS total_amount
                         FROM booking_facts AS b
                    )
                    SELECT daily.total_amount FROM daily'''
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(Cursor(), query, dataset_id='report')
            lineage = _runtime_column_lineage_for('report')
        self.assertEqual(lineage, [{
            'column': 'total_amount',
            'depends_on': [{'dataset_id': 'booking_facts', 'column': 'amount_cents'}],
        }])

    def test_runtime_lineage_does_not_report_subquery_aliases_as_physical_sources(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        query = '''SELECT q.total_amount
                     FROM (SELECT SUM(b.amount_cents) AS total_amount
                             FROM booking_facts AS b) AS q'''
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(Cursor(), query, dataset_id='report')
            lineage = _runtime_column_lineage_for('report')
        self.assertEqual(lineage, [{
            'column': 'total_amount',
            'depends_on': [{'dataset_id': 'booking_facts', 'column': 'amount_cents'}],
        }])

    def test_runtime_lineage_resolves_union_branches_to_physical_sources(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        query = '''SELECT combined.amount_cents
                     FROM (SELECT amount_cents FROM booking_facts
                           UNION ALL
                           SELECT amount_cents FROM archived_facts) AS combined'''
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(Cursor(), query, dataset_id='report')
            lineage = _runtime_column_lineage_for('report')
        self.assertEqual(lineage, [{
            'column': 'amount_cents',
            'depends_on': [
                {'dataset_id': 'booking_facts', 'column': 'amount_cents'},
                {'dataset_id': 'archived_facts', 'column': 'amount_cents'},
            ],
        }])

    def test_runtime_lineage_resolves_nested_cte_and_subquery_aliases(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        query = '''WITH base AS (
                       SELECT amount_cents AS amount FROM booking_facts
                    ), totals AS (
                       SELECT SUM(b.amount) AS total FROM base AS b
                    )
                    SELECT q.total FROM (SELECT t.total FROM totals AS t) AS q'''
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(Cursor(), query, dataset_id='report')
            lineage = _runtime_column_lineage_for('report')
        self.assertEqual(lineage, [{
            'column': 'total',
            'depends_on': [{'dataset_id': 'booking_facts', 'column': 'amount_cents'}],
        }])

    def test_runtime_lineage_recursive_cte_terminates_and_keeps_physical_source(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        query = '''WITH RECURSIVE tree(id, parent_id) AS (
                       SELECT n.id, n.parent_id FROM nodes AS n WHERE n.parent_id IS NULL
                       UNION ALL
                       SELECT n.id, n.parent_id FROM nodes AS n
                         JOIN tree AS t ON n.parent_id = t.id
                    )
                    SELECT t.id FROM tree AS t'''
        with self.isolated_runtime_lineage(runtime):
            _execute_with_column_lineage(Cursor(), query, dataset_id='report')
            lineage = _runtime_column_lineage_for('report')
        self.assertTrue(lineage)
        self.assertEqual({dependency['dataset_id'] for item in lineage
                          for dependency in item['depends_on']}, {'nodes'})

    def test_runtime_lineage_discards_partial_scope_parse_but_executes_query(self):
        from sqlglot import parse_one
        from sqlglot.optimizer.scope import build_scope

        class Cursor:
            def __init__(self):
                self.executed = False

            def execute(self, _sql, _params):
                self.executed = True
                return 'executed'

        actual_scope = build_scope(parse_one(
            'SELECT f.amount_cents, f.booking_id FROM booking_facts f', read='postgres'))

        class PartialScope:
            sources = actual_scope.sources
            columns = actual_scope.columns[:1]

        class BrokenRoot:
            @staticmethod
            def traverse():
                yield PartialScope()
                raise RuntimeError('synthetic_scope_walk_failure')

        runtime = {}
        cursor = Cursor()
        with self.isolated_runtime_lineage(runtime), \
                patch('sqlglot.optimizer.scope.build_scope', return_value=BrokenRoot()):
            result = _execute_with_column_lineage(
                cursor, 'SELECT f.amount_cents, f.booking_id FROM booking_facts f',
                dataset_id='report')
        self.assertEqual(result, 'executed')
        self.assertTrue(cursor.executed)
        self.assertEqual(runtime, {})

    def test_runtime_lineage_omits_values_and_table_function_aliases(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        queries = (
            ('SELECT v.column1 FROM (VALUES (1), (2)) AS v(column1)', ()),
            ('SELECT x.value FROM jsonb_to_recordset(%s) AS x(value integer)', ('[]',)),
        )
        for query, params in queries:
            with self.subTest(query=query):
                runtime = {}
                with self.isolated_runtime_lineage(runtime):
                    _execute_with_column_lineage(
                        Cursor(), query, params, dataset_id='report')
                self.assertEqual(runtime, {})

    def test_lineage_storage_failure_does_not_fail_successful_analytics_query(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        with tempfile.TemporaryDirectory() as directory, \
                patch('analytics_server._RUNTIME_COLUMN_LINEAGE', runtime), \
                patch('analytics_server._monitoring_db',
                      return_value=Path(directory) / 'missing' / 'monitoring.sqlite3'):
            result = _execute_with_column_lineage(
                Cursor(), 'select amount_cents from booking_facts', dataset_id='report')
        self.assertEqual(result, 'executed')
        self.assertIn('report', runtime)

    def test_lineage_filesystem_errors_fall_back_to_process_cache(self):
        class Cursor:
            @staticmethod
            def execute(_sql, _params):
                return 'executed'

        runtime = {}
        with patch('analytics_server._RUNTIME_COLUMN_LINEAGE', runtime), \
                patch('analytics_server._monitoring_db',
                      side_effect=PermissionError('synthetic filesystem denial')):
            result = _execute_with_column_lineage(
                Cursor(), 'select amount_cents from booking_facts', dataset_id='report')
            lineage = _runtime_column_lineage_for('report')
        self.assertEqual(result, 'executed')
        self.assertEqual(lineage, [{
            'column': 'amount_cents',
            'depends_on': [{'dataset_id': 'booking_facts', 'column': 'amount_cents'}],
        }])

    def test_failed_runtime_query_is_not_reported_as_column_access(self):
        class FailingCursor:
            def execute(self, _sql, _params):
                raise RuntimeError('synthetic query failure')

        runtime = {}
        with self.isolated_runtime_lineage(runtime):
            with self.assertRaisesRegex(RuntimeError, 'synthetic query failure'):
                _execute_with_column_lineage(
                    FailingCursor(), 'select amount_cents from booking_facts',
                    dataset_id='daily_revenue')
        self.assertEqual(runtime, {})

    def test_runtime_lineage_omits_sensitive_columns_and_dependencies(self):
        runtime = {'daily_revenue': [
            {'table': 'booking_facts', 'column': 'amount_cents', 'query': 'synthetic query'},
            {'table': 'customers', 'column': 'customer_email', 'query': 'synthetic query'},
            {'table': 'credentials', 'column': 'api_token', 'query': 'synthetic query'},
            {'table': 'payments', 'column': 'card_number_hash', 'query': 'synthetic query'},
            {'table': 'customers', 'column': 'social_security_number', 'query': 'synthetic query'},
            {'table': 'customers', 'column': 'customerEmail', 'query': 'synthetic query'},
            {'table': 'customers', 'column': 'emailAddress', 'query': 'synthetic query'},
            {'table': 'customers', 'column': 'customerID', 'query': 'synthetic query'},
            {'table': 'customers', 'column': 'firstName', 'query': 'synthetic query'},
        ]}
        with self.isolated_runtime_lineage(runtime):
            result = _runtime_column_lineage_for('daily_revenue')
        self.assertEqual(result, [
            {'column': 'amount_cents',
             'depends_on': [{'dataset_id': 'booking_facts', 'column': 'amount_cents'}]},
        ])

    def test_runtime_lineage_omits_manifest_classified_columns(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.daily_revenue': {'name': 'daily_revenue', 'resource_type': 'model',
                'depends_on': {'nodes': []}, 'columns': {'private_metric': {}}}}, 'sources': {
            'source.demo.warehouse.facts': {'name': 'facts', 'resource_type': 'source',
                'columns': {'private_metric': {'meta': {'classification': 'restricted'}}}}}}
        runtime = {'daily_revenue': [
            {'table': 'facts', 'column': 'private_metric', 'query': 'synthetic query'},
        ]}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}), \
                    self.isolated_runtime_lineage(runtime):
                result = _dataset_lineage('daily_revenue')
        self.assertEqual(result['columns'], [])
        self.assertEqual(result['column_lineage'], [])

    def test_model_dependencies_and_columns_come_from_manifest(self):
        manifest = {
            'metadata': {'generated_at': '2026-12-21T10:00:00Z'},
            'nodes': {
                'model.demo.daily_revenue': {
                    'name': 'daily_revenue', 'resource_type': 'model', 'package_name': 'demo',
                    'config': {'meta': {'owner': 'finance-analytics',
                                        'classification': 'internal',
                                        'retention': '90d',
                                        'grain': 'event_date,currency_code'}},
                    'depends_on': {'nodes': ['source.demo.warehouse.booking_facts']},
                    'columns': {'event_date': {'config': {'meta': {'classification': 'internal'}}},
                                'revenue_cents': {'meta': {'classification': 'public'}},
                                'customer_email': {},
                                'api_token': {'meta': {'classification': 'public'}}},
                },
            },
            'sources': {
                'source.demo.warehouse.booking_facts': {
                    'name': 'booking_facts', 'resource_type': 'source', 'package_name': 'demo',
                    'depends_on': {'nodes': []}, 'columns': {'booking_id': {}, 'amount_cents': {}},
                },
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('daily_revenue')
        self.assertEqual(result['depends_on'], ['booking_facts'])
        self.assertEqual(result['columns'], ['event_date', 'revenue_cents'])
        self.assertEqual(result['column_classification'], {
            'event_date': 'internal', 'revenue_cents': 'public'})
        self.assertEqual(result['manifest_generated_at'], '2026-12-21T10:00:00Z')
        self.assertEqual(result['owner'], 'finance-analytics')
        self.assertEqual(result['classification'], 'internal')
        self.assertEqual(result['retention'], '90d')
        self.assertEqual(result['grain'], 'event_date,currency_code')
        self.assertEqual(result['metadata_kind'], 'dbt_manifest_dependency_graph')
        self.assertEqual(result['manifest_status'], 'loaded')
        self.assertFalse(result['runtime_column_level_lineage'])

    def test_malformed_manifest_governance_values_fail_back_to_explicit_defaults(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.daily_revenue': {
                'name': 'daily_revenue', 'resource_type': 'model',
                'meta': {'owner': {'unexpected': 'object'}, 'retention': ['90d'],
                         'grain': ['event_date']},
                'columns': {'event_date': {}},
            }}, 'sources': {}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('daily_revenue')
        self.assertEqual(result['owner'], 'unassigned')
        self.assertEqual(result['classification'], 'unspecified')
        self.assertEqual(result['retention'], 'unspecified')
        self.assertEqual(result['grain'], 'unspecified')

    def test_malformed_manifest_fallback_is_explicitly_marked_invalid(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text('{not valid json')
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('gold_daily_revenue')
        self.assertEqual(result['metadata_kind'], 'declared_pipeline_contract')
        self.assertEqual(result['manifest_status'], 'invalid')

    def test_manifest_without_requested_gold_model_marks_declared_fallback(self):
        manifest = {'metadata': {}, 'nodes': {}, 'sources': {}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('gold_daily_revenue')
        self.assertEqual(result['metadata_kind'], 'declared_pipeline_contract')
        self.assertEqual(result['manifest_status'], 'dataset_not_in_manifest')

    def test_duplicate_manifest_resource_names_are_not_resolved_arbitrarily(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.first.daily_revenue': {
                'name': 'daily_revenue', 'resource_type': 'model',
                'package_name': 'first', 'columns': {'first_metric': {}},
            },
            'model.second.daily_revenue': {
                'name': 'daily_revenue', 'resource_type': 'model',
                'package_name': 'second', 'columns': {'second_metric': {}},
            }}, 'sources': {}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                with self.assertRaisesRegex(KeyError, 'dataset_not_found'):
                    _dataset_lineage('daily_revenue')

    def test_authenticated_lineage_route_serves_manifest_columns_and_hides_pii(self):
        manifest = {'metadata': {'generated_at': '2026-12-21T10:00:00Z'}, 'nodes': {
            'model.demo.daily_revenue': {'name': 'daily_revenue', 'resource_type': 'model',
                'meta': {'grain': 'event_date,currency_code'},
                'depends_on': {'nodes': []}, 'columns': {'event_date': {}, 'customer_email': {}}}}, 'sources': {}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path),
                                         'DATAFORGE_ANALYTICS_TOKEN': 'lineage-test-token'}):
                with patch('analytics_server.TOKEN', 'lineage-test-token'):
                    statuses = []
                    def start_response(status, _headers):
                        statuses.append(status)
                    base = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/lineage',
                            'QUERY_STRING': 'dataset_id=daily_revenue', 'wsgi.input': io.BytesIO(b''),
                            'CONTENT_LENGTH': '0'}
                    b''.join(application(base.copy(), start_response))
                    self.assertEqual(statuses.pop(), '401 Unauthorized')
                    body = b''.join(application({**base, 'HTTP_AUTHORIZATION': 'Bearer lineage-test-token'}, start_response))
        self.assertEqual(statuses[-1], '200 OK')
        self.assertEqual(json.loads(body)['columns'], ['event_date'])
        self.assertEqual(json.loads(body)['grain'], 'event_date,currency_code')
        self.assertNotIn(b'customer_email', body)

    def test_authenticated_lineage_route_returns_governance_defaults_without_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            missing_manifest = Path(directory) / 'missing-manifest.json'
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(missing_manifest)}), \
                    patch('analytics_server.TOKEN', 'lineage-test-token'):
                statuses = []

                def start_response(status, _headers):
                    statuses.append(status)

                environ = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/lineage',
                           'QUERY_STRING': 'dataset_id=gold_daily_revenue',
                           'wsgi.input': io.BytesIO(b''), 'CONTENT_LENGTH': '0',
                           'HTTP_AUTHORIZATION': 'Bearer lineage-test-token'}
                body = b''.join(application(environ, start_response))

        self.assertEqual(statuses, ['200 OK'])
        result = json.loads(body)
        self.assertEqual(result['metadata_kind'], 'declared_pipeline_contract')
        self.assertEqual(result['manifest_status'], 'missing')
        self.assertEqual(result['owner'], 'unassigned')
        self.assertEqual(result['classification'], 'unspecified')
        self.assertEqual(result['retention'], 'unspecified')
        self.assertEqual(result['grain'], 'event_date,currency_code')

    def test_authenticated_lineage_route_returns_governance_and_redacts_sensitive_columns(self):
        manifest = {'metadata': {'generated_at': '2026-12-22T00:00:00Z'}, 'nodes': {
            'model.demo.daily_revenue': {
                'name': 'daily_revenue', 'resource_type': 'model',
                'config': {'meta': {'owner': 'finance-analytics',
                                    'classification': 'internal', 'retention': '90d'}},
                'compiled_code': 'select c.email as customerEmail, '
                                 'c.amount_cents as total_revenue from customers c',
                'columns': {
                    'customerEmail': {'meta': {'classification': 'restricted'}},
                    'total_revenue': {'config': {'meta': {'classification': 'public'}}},
                }},
            }, 'sources': {
                'source.demo.crm.customers': {
                    'name': 'customers', 'resource_type': 'source',
                    'columns': {'email': {'meta': {'classification': 'pii'}},
                                'amount_cents': {'meta': {'classification': 'internal'}}},
                }}}
        with tempfile.TemporaryDirectory() as directory, \
                patch.dict(os.environ, {
                    'DATAFORGE_DBT_MANIFEST_PATH': str(Path(directory) / 'manifest.json'),
                    'DATAFORGE_LINEAGE_TOKEN': 'governance-test-token'}), \
                patch('analytics_server.TOKEN', 'analytics-test-token'):
            manifest_path = Path(directory) / 'manifest.json'
            manifest_path.write_text(json.dumps(manifest))
            statuses = []

            def start_response(status, _headers):
                statuses.append(status)

            environ = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/lineage',
                       'QUERY_STRING': 'dataset_id=daily_revenue',
                       'wsgi.input': io.BytesIO(b''), 'CONTENT_LENGTH': '0',
                       'HTTP_AUTHORIZATION': 'Bearer governance-test-token'}
            body = b''.join(application(environ, start_response))
        result = json.loads(body)
        self.assertEqual(statuses, ['200 OK'])
        self.assertEqual(result['owner'], 'finance-analytics')
        self.assertEqual(result['classification'], 'internal')
        self.assertEqual(result['retention'], '90d')
        self.assertEqual(result['column_classification'], {'total_revenue': 'public'})
        self.assertNotIn('customerEmail', body.decode())
        self.assertNotIn('email', body.decode())

    def test_governance_token_scopes_lineage_away_from_analytics_bearer(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH':
                                        str(Path(directory) / 'missing-manifest.json'),
                                        'DATAFORGE_LINEAGE_TOKEN': 'governance-test-token'}), \
                patch('analytics_server.TOKEN', 'analytics-test-token'):
            responses = []
            for token in ('analytics-test-token', 'governance-test-token'):
                statuses = []

                def start_response(status, _headers):
                    statuses.append(status)

                environ = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/lineage',
                           'QUERY_STRING': 'dataset_id=gold_daily_revenue',
                           'wsgi.input': io.BytesIO(b''), 'CONTENT_LENGTH': '0',
                           'HTTP_AUTHORIZATION': f'Bearer {token}'}
                body = b''.join(application(environ, start_response))
                responses.append((statuses, json.loads(body)))
        self.assertEqual(responses[0], (['401 Unauthorized'], {'error': 'unauthorized'}))
        self.assertEqual(responses[1][0], ['200 OK'])
        self.assertEqual(responses[1][1]['dataset_id'], 'gold_daily_revenue')

    def test_lineage_route_rejects_duplicate_dataset_id_parameters(self):
        with patch('analytics_server.TOKEN', 'lineage-test-token'):
            statuses = []

            def start_response(status, _headers):
                statuses.append(status)

            environ = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/lineage',
                       'QUERY_STRING': 'dataset_id=gold_daily_revenue&dataset_id=forecast_model',
                       'wsgi.input': io.BytesIO(b''), 'CONTENT_LENGTH': '0',
                       'HTTP_AUTHORIZATION': 'Bearer lineage-test-token'}
            body = b''.join(application(environ, start_response))

        self.assertEqual(statuses, ['400 Bad Request'])
        self.assertEqual(json.loads(body), {'error': 'duplicate_query_parameter'})

    def test_authenticated_lineage_route_exposes_successful_runtime_accesses(self):
        class Cursor:
            def execute(self, _sql, _params):
                return 'executed'

        runtime = {}
        query = ('SELECT amount_cents, customer_email FROM booking_facts '
                 'WHERE booking_id = %s')
        with self.isolated_runtime_lineage(runtime), \
                patch('analytics_server.TOKEN', 'lineage-test-token'):
            _execute_with_column_lineage(
                Cursor(), query, ('synthetic-booking',), dataset_id='canonical_booking_events')
            runtime.clear()  # the route must read the persisted observations
            statuses = []

            def start_response(status, _headers):
                statuses.append(status)

            environ = {'REQUEST_METHOD': 'GET', 'PATH_INFO': '/v1/lineage',
                       'QUERY_STRING': 'dataset_id=canonical_booking_events',
                       'wsgi.input': io.BytesIO(b''), 'CONTENT_LENGTH': '0',
                       'HTTP_AUTHORIZATION': 'Bearer lineage-test-token'}
            body = b''.join(application(environ, start_response))

        result = json.loads(body)
        columns = {entry['column'] for entry in result['column_lineage']}
        self.assertEqual(statuses, ['200 OK'])
        self.assertTrue(result['runtime_column_level_lineage'])
        self.assertEqual(result['column_lineage_kind'], 'runtime_column_access_observations')
        self.assertIn('amount_cents', columns)
        self.assertNotIn('customer_email', columns)
        self.assertNotIn(query.encode(), body)

    def test_invalid_manifest_falls_back_to_declared_contract(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text('{invalid')
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('gold_daily_revenue')
        self.assertEqual(result['depends_on'], ['booking_facts'])
        self.assertEqual(result['metadata_kind'], 'declared_pipeline_contract')
        self.assertEqual(result['owner'], 'unassigned')
        self.assertEqual(result['retention'], 'unspecified')

    def test_manifest_sql_reports_column_dependencies(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.daily_revenue': {'name': 'daily_revenue', 'resource_type': 'model',
                'depends_on': {'nodes': ['source.demo.warehouse.booking_facts']},
                'compiled_code': 'select sum(f.amount_cents) as revenue_cents, f.currency_code '
                                 'from booking_facts f group by f.currency_code',
                'columns': {'revenue_cents': {}, 'currency_code': {}}}},
            'sources': {'source.demo.warehouse.booking_facts': {'name': 'booking_facts',
                'resource_type': 'source', 'columns': {'amount_cents': {}, 'currency_code': {}}}}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('daily_revenue')
        self.assertFalse(result['runtime_column_level_lineage'])
        self.assertTrue(result['column_level_lineage'])
        self.assertEqual(result['column_lineage'], [
            {'column': 'revenue_cents', 'depends_on': [{'dataset_id': 'booking_facts', 'column': 'amount_cents'}]},
            {'column': 'currency_code', 'depends_on': [{'dataset_id': 'booking_facts', 'column': 'currency_code'}]},
        ])

    def test_manifest_sql_omits_ambiguous_unqualified_join_column(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.joined_report': {
                'name': 'joined_report', 'resource_type': 'model',
                'compiled_code': 'select shared_metric as metric from facts f '
                                 'join dimensions d on f.id = d.id',
                'columns': {'metric': {}, 'fact_amount': {}},
            }}, 'sources': {
            'source.demo.warehouse.facts': {
                'name': 'facts', 'resource_type': 'source',
                'columns': {'shared_metric': {}, 'amount_cents': {}, 'id': {}},
            },
            'source.demo.warehouse.dimensions': {
                'name': 'dimensions', 'resource_type': 'source',
                'columns': {'shared_metric': {}, 'label': {}, 'id': {}},
            }}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('joined_report')
        self.assertNotIn('metric', [entry['column'] for entry in result['column_lineage']])

    def test_manifest_sql_omits_table_name_shared_by_multiple_sources(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.daily_revenue': {
                'name': 'daily_revenue', 'resource_type': 'model',
                'compiled_code': 'select amount_cents as revenue from facts',
                'columns': {'revenue': {}},
            }}, 'sources': {
            'source.one.warehouse.facts': {
                'name': 'facts', 'resource_type': 'source',
                'schema': 'warehouse', 'columns': {'amount_cents': {}},
            },
            'source.two.archive.facts': {
                'name': 'facts', 'resource_type': 'source',
                'schema': 'archive', 'columns': {'amount_cents': {}},
            }}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('daily_revenue')
        self.assertNotIn('revenue', [entry['column'] for entry in result['column_lineage']])

    def test_manifest_lineage_marks_wildcard_projections_but_not_count_star(self):
        cases = (
            ('select * from facts', True),
            ('select f.* from facts f', True),
            ('select count(*) as row_count from facts', False),
        )
        for sql, expected in cases:
            with self.subTest(sql=sql), tempfile.TemporaryDirectory() as directory:
                manifest = {'metadata': {}, 'nodes': {
                    'model.demo.daily_revenue': {
                        'name': 'daily_revenue', 'resource_type': 'model',
                        'compiled_code': sql, 'columns': {'row_count': {}},
                    }}, 'sources': {'source.demo.warehouse.facts': {
                        'name': 'facts', 'resource_type': 'source',
                        'columns': {'amount_cents': {}},
                    }}}
                path = Path(directory) / 'manifest.json'
                path.write_text(json.dumps(manifest))
                with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                    result = _dataset_lineage('daily_revenue')
            self.assertEqual(result['column_lineage_has_wildcard_projection'], expected)

    def test_uncompiled_jinja_sql_is_not_claimed_as_column_lineage(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.daily_revenue': {'name': 'daily_revenue', 'resource_type': 'model',
                'depends_on': {'nodes': []}, 'raw_code': "select * from {{ source('warehouse', 'facts') }}",
                'columns': {'amount_cents': {}}}}, 'sources': {}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('daily_revenue')
        self.assertFalse(result['runtime_column_level_lineage'])
        self.assertEqual(result['column_lineage'], [])

    def test_sensitive_columns_are_removed_from_static_lineage(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.customer_report': {'name': 'customer_report', 'resource_type': 'model',
                'depends_on': {'nodes': ['source.demo.crm.customers']},
                'compiled_code': 'select c.email as customer_email, c.region as region '
                                 'from customers c',
                'columns': {'customer_email': {}, 'region': {}}}},
            'sources': {'source.demo.crm.customers': {'name': 'customers', 'resource_type': 'source',
                'columns': {'email': {}, 'region': {}}}}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('customer_report')
        self.assertEqual(result['columns'], ['region'])
        self.assertEqual(result['column_lineage'], [
            {'column': 'region', 'depends_on': [{'dataset_id': 'customers', 'column': 'region'}]},
        ])

    def test_sensitive_camel_case_columns_are_removed_from_static_lineage(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.customer_report': {'name': 'customer_report', 'resource_type': 'model',
                'depends_on': {'nodes': ['source.demo.crm.customers']},
                'compiled_code': 'select c.email as customerEmail, c.region as region '
                                 'from customers c',
                'columns': {'customerEmail': {}, 'region': {}}}},
            'sources': {'source.demo.crm.customers': {'name': 'customers', 'resource_type': 'source',
                'columns': {'email': {}, 'region': {}}}}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('customer_report')
        self.assertEqual(result['columns'], ['region'])
        self.assertEqual(result['column_lineage'], [
            {'column': 'region', 'depends_on': [{'dataset_id': 'customers', 'column': 'region'}]},
        ])

    def test_sensitive_classifications_are_case_and_whitespace_insensitive(self):
        classifications = {
            'restricted_metric': ' Restricted ',
            'pii_metric': ' PII ',
            'public_metric': ' internal ',
        }
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.report': {
                'name': 'report', 'resource_type': 'model',
                'compiled_code': 'select r.restricted_value as restricted_metric, '
                                 'r.pii_value as pii_metric, r.public_value as public_metric '
                                 'from source_report r',
                'columns': {name: {'meta': {'classification': classification}}
                            for name, classification in classifications.items()},
            }}, 'sources': {'source.demo.warehouse.source_report': {
                'name': 'source_report', 'resource_type': 'source',
                'columns': {'restricted_value': {'meta': {'classification': 'RESTRICTED'}},
                            'pii_value': {'meta': {'classification': 'pii'}},
                            'public_value': {'meta': {'classification': 'internal'}}},
            }}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}):
                result = _dataset_lineage('report')
        self.assertEqual(result['columns'], ['public_metric'])
        self.assertEqual(result['column_lineage'], [
            {'column': 'public_metric',
             'depends_on': [{'dataset_id': 'source_report', 'column': 'public_value'}]},
        ])

    def test_composite_sensitive_classifications_and_financial_identifiers_are_hidden(self):
        manifest = {'metadata': {}, 'nodes': {
            'model.demo.report': {
                'name': 'report', 'resource_type': 'model',
                'columns': {
                    'safe_total': {'meta': {'classification': 'internal'}},
                    'private_total': {'meta': {'classification': 'confidential-pii'}},
                    'card_number_hash': {'meta': {'classification': 'public'}},
                    'region': {},
                },
            }}, 'sources': {}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.dict(os.environ, {'DATAFORGE_DBT_MANIFEST_PATH': str(path)}), \
                    self.isolated_runtime_lineage({}):
                result = _dataset_lineage('report')
        self.assertEqual(result['columns'], ['region', 'safe_total'])


if __name__ == '__main__':
    unittest.main()
