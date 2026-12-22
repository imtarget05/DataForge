import sqlite3
import tempfile
import unittest
from pathlib import Path

from scripts.e2e_artifact_restore import database_tables, files_under


class ArtifactRestoreContractTests(unittest.TestCase):
    def test_file_inventory_hashes_only_non_database_artifacts(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifact = root / 'artifacts' / 'candidate.json'
            artifact.parent.mkdir()
            artifact.write_text('{"candidate":"synthetic"}')
            (artifact.parent / 'tracking.sqlite3').touch()
            (root / 'mlruns' / 'run' / 'meta.yaml').parent.mkdir(parents=True)
            (root / 'mlruns' / 'run' / 'meta.yaml').write_text('run_id: synthetic')

            first = files_under(root)
            artifact.write_text('{"candidate":"updated-synthetic"}')
            second = files_under(root)

        self.assertEqual(set(first), {'artifacts/candidate.json', 'mlruns/run/meta.yaml'})
        self.assertNotEqual(first['artifacts/candidate.json'], second['artifacts/candidate.json'])
        self.assertEqual(first['mlruns/run/meta.yaml'], second['mlruns/run/meta.yaml'])

    def test_sqlite_restore_inventory_counts_tables_without_mutating_source(self):
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / 'tracking.sqlite3'
            with sqlite3.connect(database) as connection:
                connection.execute('CREATE TABLE synthetic_runs (run_id text PRIMARY KEY)')
                connection.executemany('INSERT INTO synthetic_runs VALUES (?)',
                                       [('run-a',), ('run-b',)])
            before = database.read_bytes()
            counts = database_tables(database)
            after = database.read_bytes()

        self.assertEqual(counts, {'synthetic_runs': 2})
        self.assertEqual(after, before)

    def test_invalid_sqlite_file_fails_integrity_check(self):
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / 'broken.sqlite3'
            database.write_bytes(b'not a sqlite database')
            with self.assertRaisesRegex(RuntimeError, 'sqlite_integrity_failed:broken.sqlite3'):
                database_tables(database)


if __name__ == '__main__':
    unittest.main()
