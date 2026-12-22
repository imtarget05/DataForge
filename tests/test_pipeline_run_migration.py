import contextlib
import io
import os
import runpy
import unittest
from unittest.mock import MagicMock, patch


SCRIPT = 'scripts/migrate_pipeline_run_pipelines.py'


def migration_mocks(table_exists=True):
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor
    connection.__enter__.return_value = connection
    cursor.__enter__.return_value = cursor
    cursor.fetchone.return_value = ('public.data_pipeline_runs',) if table_exists else (None,)
    return connection, cursor


class PipelineRunMigrationTests(unittest.TestCase):
    def test_migration_provisions_or_updates_ledger_and_failure_diagnostics(self):
        connection, cursor = migration_mocks()
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused'}), \
                patch('psycopg2.connect', return_value=connection), \
                contextlib.redirect_stdout(io.StringIO()):
            runpy.run_path(SCRIPT, run_name='dataforge_migration_test')

        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertEqual(len(statements), 4)
        self.assertIn('CREATE TABLE IF NOT EXISTS data_pipeline_runs', statements[0])
        self.assertIn('DROP CONSTRAINT IF EXISTS', statements[1])
        self.assertIn("'transport_revenue','cdc_revenue_mart'", statements[2])
        self.assertIn('ADD COLUMN IF NOT EXISTS failure_kind text', statements[3])
        connection.__exit__.assert_called_once_with(None, None, None)

    def test_missing_ledger_is_created_by_explicit_migration(self):
        connection, cursor = migration_mocks(table_exists=False)
        with patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://synthetic-unused'}), \
                patch('psycopg2.connect', return_value=connection), \
                contextlib.redirect_stdout(io.StringIO()):
            runpy.run_path(SCRIPT, run_name='dataforge_migration_test')

        self.assertEqual(cursor.execute.call_count, 4)
        self.assertIn('CREATE TABLE IF NOT EXISTS data_pipeline_runs', cursor.execute.call_args_list[0].args[0])
        connection.__exit__.assert_called_once()
        self.assertIsNone(connection.__exit__.call_args.args[0])


if __name__ == '__main__':
    unittest.main()
