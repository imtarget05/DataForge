"""Fail-closed identity checks for the hosted Gold publication fixture."""
import unittest
from unittest.mock import MagicMock, call

from scripts.gold_ci_isolation import run_ci_database, validated_ci_database_url


class GoldCiIsolationTests(unittest.TestCase):
    def test_only_explicit_loopback_fixture_database_is_accepted(self):
        url = 'postgresql://fixture:synthetic-ci-only@127.0.0.1:5432/dataforge_gold_ci'
        self.assertEqual(validated_ci_database_url({
            'DATAFORGE_E2E_GOLD_DATABASE_URL': url,
            'DATAFORGE_E2E_GOLD_ISOLATED': '1',
        }), url)
        for environment in (
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('127.0.0.1', 'db.internal'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('dataforge_gold_ci', 'warehouse'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('fixture:', 'admin:'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('postgresql://', 'mysql://'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('synthetic-ci-only', 'other-password'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace(':5432/', ':5433/'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url + '?sslmode=disable',
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url + '#untrusted',
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
        ):
            with self.subTest(environment=environment):
                with self.assertRaises(ValueError):
                    validated_ci_database_url(environment)

    @staticmethod
    def valid_environment():
        return {
            'DATAFORGE_E2E_GOLD_DATABASE_URL':
                'postgresql://fixture:synthetic-ci-only@127.0.0.1:5432/dataforge_gold_ci',
            'DATAFORGE_E2E_GOLD_ISOLATED': '1',
        }

    @staticmethod
    def mock_postgres():
        postgres = MagicMock()
        first_raw = MagicMock()
        first_db = first_raw.__enter__.return_value
        first_cursor = first_db.cursor.return_value.__enter__.return_value
        second_raw = MagicMock()
        second_db = second_raw.__enter__.return_value
        second_cursor = second_db.cursor.return_value.__enter__.return_value
        postgres.connect.side_effect = [first_raw, second_raw]
        postgres.extensions.make_dsn.return_value = 'synthetic-schema-dsn'
        return postgres, first_cursor, second_cursor

    def test_ci_database_cleanup_targets_only_generated_schema_after_success(self):
        postgres, create_cursor, drop_cursor = self.mock_postgres()
        exercise = MagicMock()

        run_ci_database(self.valid_environment(), postgres, exercise)

        url = self.valid_environment()['DATAFORGE_E2E_GOLD_DATABASE_URL']
        postgres.connect.assert_has_calls([call(url), call(url)])
        create_sql = create_cursor.execute.call_args.args[0]
        drop_sql = drop_cursor.execute.call_args.args[0]
        schema = create_sql.removeprefix('CREATE SCHEMA ')
        self.assertRegex(schema, r'^gold_fixture_[0-9a-f]{32}$')
        self.assertEqual(drop_sql, f'DROP SCHEMA {schema} CASCADE')
        postgres.extensions.make_dsn.assert_called_once_with(url,
                                                              options='-csearch_path=' + schema)
        exercise.assert_called_once_with('synthetic-schema-dsn')

    def test_ci_database_cleanup_runs_after_synthetic_exercise_failure(self):
        postgres, create_cursor, drop_cursor = self.mock_postgres()
        exercise = MagicMock(side_effect=RuntimeError('synthetic_failure'))

        with self.assertRaisesRegex(RuntimeError, 'synthetic_failure'):
            run_ci_database(self.valid_environment(), postgres, exercise)

        create_sql = create_cursor.execute.call_args.args[0]
        schema = create_sql.removeprefix('CREATE SCHEMA ')
        self.assertEqual(drop_cursor.execute.call_args.args[0],
                         f'DROP SCHEMA {schema} CASCADE')

    def test_invalid_ci_database_identity_fails_before_connection(self):
        postgres, _, _ = self.mock_postgres()
        environment = self.valid_environment()
        environment['DATAFORGE_E2E_GOLD_DATABASE_URL'] = environment[
            'DATAFORGE_E2E_GOLD_DATABASE_URL'].replace('dataforge_gold_ci', 'source_db')

        with self.assertRaisesRegex(ValueError, 'gold_ci_database_identity_invalid'):
            run_ci_database(environment, postgres, MagicMock())

        postgres.connect.assert_not_called()


if __name__ == '__main__':
    unittest.main()
