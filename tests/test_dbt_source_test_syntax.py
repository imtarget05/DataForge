import unittest
import sqlite3
from pathlib import Path
import re

import yaml
from sqlglot import transpile


class DbtSourceTestSyntaxTests(unittest.TestCase):
    def test_sources_tables_and_lineage_models_declare_governance_metadata(self):
        root = Path(__file__).resolve().parents[1] / 'dbt/models'
        sources = yaml.safe_load((root / 'sources.yml').read_text())
        lineage = yaml.safe_load((root / 'lineage.yml').read_text())
        required = {'owner', 'classification', 'retention'}

        for source in sources.get('sources', []):
            self.assertTrue(required <= set(source.get('meta', {})), source['name'])
            for table in source.get('tables', []):
                with self.subTest(resource=table['name']):
                    self.assertTrue(required <= set(table.get('meta', {})))

        expected_grains = {
            'fact_booking_state': 'booking_id',
            'cdc_fact_booking_state': 'booking_id',
            'gold_daily_revenue': 'event_date,currency_code',
            'cdc_gold_daily_revenue': 'event_date,currency_code',
        }
        tables = {table['name']: table for source in sources.get('sources', [])
                  for table in source.get('tables', [])}
        for name, grain in expected_grains.items():
            with self.subTest(resource=name, contract='grain'):
                self.assertEqual(tables[name].get('meta', {}).get('grain'), grain)

        for model in lineage.get('models', []):
            with self.subTest(resource=model['name']):
                self.assertTrue(required <= set(model.get('meta', {})))
                self.assertEqual(model.get('meta', {}).get('grain'),
                                 'event_date,currency_code')
                columns = {column['name']: column for column in model.get('columns', [])}
                for key in ('event_date', 'currency_code'):
                    with self.subTest(resource=model['name'], column=key):
                        self.assertIn('not_null', columns[key].get('tests', []))

    def test_parameterized_generic_tests_use_dbt_19_argument_shape(self):
        path = Path(__file__).resolve().parents[1] / 'dbt/models/sources.yml'
        document = yaml.safe_load(path.read_text())
        for source in document.get('sources', []):
            for table in source.get('tables', []):
                for column in table.get('columns', []):
                    for test in column.get('tests', []):
                        if not isinstance(test, dict):
                            continue
                        for test_name, config in test.items():
                            with self.subTest(table=table['name'], column=column['name'],
                                              test=test_name):
                                self.assertIsInstance(config, dict)
                                self.assertNotIn('arguments', config)

    def test_both_gold_event_dates_reference_the_date_dimension(self):
        path = Path(__file__).resolve().parents[1] / 'dbt/models/sources.yml'
        document = yaml.safe_load(path.read_text())
        tables = {table['name']: table for source in document.get('sources', [])
                  for table in source.get('tables', [])}
        for table_name in ('gold_daily_revenue', 'cdc_gold_daily_revenue'):
            with self.subTest(table=table_name):
                event_date = next(column for column in tables[table_name]['columns']
                                  if column['name'] == 'event_date')
                relationship = next(test['relationships'] for test in event_date['tests']
                                    if isinstance(test, dict) and 'relationships' in test)
                self.assertEqual(relationship, {
                    'to': "source('warehouse', 'dim_date')", 'field': 'date_key'})

    def test_gold_marts_have_executable_composite_currency_grain_tests(self):
        root = Path(__file__).resolve().parents[1] / 'dbt/tests'
        cases = (
            ('gold_currency_grain_unique.sql', 'gold_daily_revenue'),
            ('cdc_gold_currency_grain_unique.sql', 'cdc_gold_daily_revenue'),
        )
        for filename, table in cases:
            with self.subTest(table=table):
                template = (root / filename).read_text()
                sql = ' '.join(template.lower().split())
                self.assertIn(f"source('warehouse', '{table}')", sql)
                self.assertIn('group by event_date, currency_code', sql)
                self.assertIn('having count(*) > 1', sql)

                executable_sql = template.replace(
                    "{{ source('warehouse', '" + table + "') }}", table,
                )
                with sqlite3.connect(':memory:') as connection:
                    connection.execute(f'create table {table} '
                                       '(event_date text, currency_code text)')
                    connection.executemany(f'insert into {table} values (?, ?)', [
                        ('2026-12-20', 'USD'), ('2026-12-20', 'EUR'),
                        ('2026-12-21', 'USD'),
                    ])
                    self.assertEqual(connection.execute(executable_sql).fetchall(), [])
                    connection.execute(f'insert into {table} values (?, ?)',
                                       ('2026-12-20', 'USD'))
                    self.assertEqual(connection.execute(executable_sql).fetchall(),
                                     [('2026-12-20', 'USD', 2)])

    def test_both_dbt_reconciliation_contracts_detect_gold_drift(self):
        root = Path(__file__).resolve().parents[1] / 'dbt'
        cases = (
            ('gold_booking_state_reconciliation', 'fact_booking_state',
             'gold_daily_revenue', 'gold_daily_reconciles_to_booking_facts.sql'),
            ('cdc_booking_state_reconciliation', 'cdc_fact_booking_state',
             'cdc_gold_daily_revenue', 'cdc_gold_reconciles_to_canonical_facts.sql'),
        )
        fact_schema = ('date_key text, currency_code text, booking_status text, '
                       'amount_cents integer, source_events integer')
        gold_schema = ('event_date text, currency_code text, revenue_cents integer, '
                       'paid_bookings integer, cancelled_bookings integer, source_events integer')
        fact_rows = [
            ('2026-12-20', 'USD', 'paid', 2500, 2),
            ('2026-12-20', 'USD', 'cancelled', 0, 1),
            ('2026-12-20', 'EUR', 'paid', 900, 1),
        ]
        gold_rows = [
            ('2026-12-20', 'USD', 2500, 1, 1, 3),
            ('2026-12-20', 'EUR', 900, 1, 0, 1),
        ]
        for model_name, fact_table, gold_table, test_file in cases:
            with self.subTest(model=model_name):
                model = (root / 'models' / f'{model_name}.sql').read_text()
                model = re.sub(
                    r"{{\s*source\(\s*'warehouse'\s*,\s*'([^']+)'\s*\)\s*}}",
                    lambda match: match.group(1), model,
                )
                test_sql = (root / 'tests' / test_file).read_text()
                test_sql = re.sub(r"{{\s*ref\(\s*'([^']+)'\s*\)\s*}}",
                                  lambda match: match.group(1), test_sql)
                sqlite_model = transpile(model, read='postgres', write='sqlite')[0]
                sqlite_test = transpile(test_sql, read='postgres', write='sqlite')[0]
                with sqlite3.connect(':memory:') as connection:
                    connection.execute(f'create table {fact_table} ({fact_schema})')
                    connection.execute(f'create table {gold_table} ({gold_schema})')
                    connection.executemany(f'insert into {fact_table} values (?, ?, ?, ?, ?)',
                                           fact_rows)
                    connection.executemany(f'insert into {gold_table} values (?, ?, ?, ?, ?, ?)',
                                           gold_rows)
                    connection.execute(
                        f'create view {model_name} as {sqlite_model}')
                    self.assertEqual(connection.execute(sqlite_test).fetchall(), [])
                    connection.execute(
                        f"update {gold_table} set revenue_cents=899 "
                        "where currency_code='EUR'")
                    drift = connection.execute(sqlite_test).fetchall()
                    self.assertEqual(len(drift), 1)
                    self.assertEqual(drift[0][1], 'EUR')

    def test_reconciliation_contracts_reject_null_and_unknown_currencies(self):
        root = Path(__file__).resolve().parents[1] / 'dbt/tests'
        cases = (
            ('gold_daily_reconciles_to_booking_facts.sql',
             'gold_booking_state_reconciliation'),
            ('cdc_gold_reconciles_to_canonical_facts.sql',
             'cdc_booking_state_reconciliation'),
        )
        columns = ('event_date text, currency_code text, fact_revenue_cents integer, '
                   'gold_revenue_cents integer, fact_paid_bookings integer, '
                   'gold_paid_bookings integer, fact_cancelled_bookings integer, '
                   'gold_cancelled_bookings integer, fact_source_events integer, '
                   'gold_source_events integer')
        rows = (
            ('2026-12-20', 'USD', 100, 100, 1, 1, 0, 0, 1, 1),
            ('2026-12-21', None, 100, 100, 1, 1, 0, 0, 1, 1),
            ('2026-12-22', 'GBP', 100, 100, 1, 1, 0, 0, 1, 1),
        )
        for filename, model_name in cases:
            with self.subTest(model=model_name):
                template = (root / filename).read_text()
                sql = re.sub(r"{{\s*ref\(\s*'([^']+)'\s*\)\s*}}",
                             lambda match: match.group(1), template)
                executable_sql = transpile(sql, read='postgres', write='sqlite')[0]
                with sqlite3.connect(':memory:') as connection:
                    connection.execute(f'create table {model_name} ({columns})')
                    connection.executemany(f'insert into {model_name} values '
                                           f'({','.join('?' for _ in range(10))})', rows)
                    failures = connection.execute(executable_sql).fetchall()
                self.assertEqual({row[1] for row in failures}, {None, 'GBP'})


if __name__ == '__main__':
    unittest.main()
