import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from scripts import e2e_artifact_restore as restore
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

    def test_sqlite_digest_detects_content_changes_with_same_row_count(self):
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / 'tracking.sqlite3'
            with sqlite3.connect(database) as connection:
                connection.execute('CREATE TABLE synthetic_runs (run_id text PRIMARY KEY)')
                connection.execute('INSERT INTO synthetic_runs VALUES (?)', ('run-a',))
            before = restore.database_digest(database)
            with sqlite3.connect(database) as connection:
                connection.execute('UPDATE synthetic_runs SET run_id=?', ('run-b',))
            after = restore.database_digest(database)

        self.assertNotEqual(before, after)

    def test_file_inventory_rejects_symlinks_without_reading_the_target(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / 'snapshot'
            outside = Path(temporary) / 'outside-secret.txt'
            (root / 'artifacts').mkdir(parents=True)
            outside.write_text('synthetic-external-content')
            (root / 'artifacts' / 'linked.txt').symlink_to(outside)
            with self.assertRaisesRegex(RuntimeError, 'snapshot_symlink_not_allowed'):
                files_under(root)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / 'snapshot'
            outside = Path(temporary) / 'outside-artifacts'
            root.mkdir()
            outside.mkdir()
            (outside / 'synthetic.txt').write_text('synthetic-external-content')
            (root / 'artifacts').symlink_to(outside, target_is_directory=True)
            with self.assertRaisesRegex(RuntimeError, 'snapshot_symlink_not_allowed'):
                files_under(root)

    def test_empty_synthetic_root_does_not_report_restore_pass(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = restore.main(Path(temporary))

        report = json.loads(output.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(report['result'], 'FAIL')
        self.assertFalse(report['restore_targets_found'])

    def test_synthetic_root_restore_verifies_files_and_sqlite_content_without_mutation(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifact = root / 'artifacts' / 'candidate.json'
            artifact.parent.mkdir()
            artifact.write_text('{"candidate":"synthetic"}')
            tracking_db = artifact.parent / 'tracking.sqlite3'
            monitoring_db = root / 'mlruns' / 'monitoring.sqlite3'
            monitoring_db.parent.mkdir()
            for database, rows in ((tracking_db, ('run-a', 'run-b')),
                                   (monitoring_db, ('request-a',))):
                with sqlite3.connect(database) as connection:
                    connection.execute('CREATE TABLE synthetic_rows (value text PRIMARY KEY)')
                    connection.executemany('INSERT INTO synthetic_rows VALUES (?)',
                                           [(row,) for row in rows])
            source_bytes = {path: path.read_bytes() for path in (artifact, tracking_db, monitoring_db)}
            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = restore.main(root)
            source_bytes_after = {path: path.read_bytes() for path in source_bytes}

        report = json.loads(output.getvalue())
        self.assertEqual(exit_code, 0)
        self.assertEqual(report['result'], 'PASS')
        self.assertTrue(report['files_match'])
        self.assertTrue(report['sqlite_table_counts_match'])
        self.assertTrue(report['sqlite_content_hashes_match'])
        self.assertTrue(report['source_unchanged'])
        self.assertEqual(report['sqlite_databases'], 2)
        self.assertEqual(source_bytes, source_bytes_after)

    def test_restore_rejects_same_count_database_with_different_content(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / 'artifacts' / 'tracking.sqlite3'
            database.parent.mkdir()
            with sqlite3.connect(database) as connection:
                connection.execute('CREATE TABLE synthetic_runs (run_id text PRIMARY KEY)')
                connection.execute('INSERT INTO synthetic_runs VALUES (?)', ('run-a',))
            original_backup = restore.backup_database

            def corrupt_restored_copy(source, target):
                original_backup(source, target)
                with sqlite3.connect(target) as connection:
                    connection.execute('UPDATE synthetic_runs SET run_id=?', ('run-b',))

            output = io.StringIO()
            with patch.object(restore, 'backup_database', side_effect=corrupt_restored_copy), \
                    redirect_stdout(output):
                exit_code = restore.main(root)

        report = json.loads(output.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(report['result'], 'FAIL')
        self.assertTrue(report['sqlite_table_counts_match'])
        self.assertFalse(report['sqlite_content_hashes_match'])
        self.assertTrue(report['source_unchanged'])

    def test_restore_detects_source_change_during_synthetic_backup(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / 'artifacts' / 'tracking.sqlite3'
            database.parent.mkdir()
            with sqlite3.connect(database) as connection:
                connection.execute('CREATE TABLE synthetic_runs (run_id text PRIMARY KEY)')
                connection.execute('INSERT INTO synthetic_runs VALUES (?)', ('run-a',))
            original_backup = restore.backup_database

            def mutate_synthetic_source(source, target):
                original_backup(source, target)
                with sqlite3.connect(source) as connection:
                    connection.execute('UPDATE synthetic_runs SET run_id=?', ('run-b',))

            output = io.StringIO()
            with patch.object(restore, 'backup_database', side_effect=mutate_synthetic_source), \
                    redirect_stdout(output):
                exit_code = restore.main(root)

        report = json.loads(output.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(report['result'], 'FAIL')
        self.assertFalse(report['source_unchanged'])

    def test_restore_detects_artifact_file_change_during_synthetic_backup(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifact = root / 'artifacts' / 'candidate.json'
            artifact.parent.mkdir()
            artifact.write_text('{"candidate":"before"}')
            database = artifact.parent / 'tracking.sqlite3'
            with sqlite3.connect(database) as connection:
                connection.execute('CREATE TABLE synthetic_runs (run_id text PRIMARY KEY)')
                connection.execute('INSERT INTO synthetic_runs VALUES (?)', ('run-a',))
            original_backup = restore.backup_database

            def mutate_artifact(source, target):
                original_backup(source, target)
                artifact.write_text('{"candidate":"after"}')

            output = io.StringIO()
            with patch.object(restore, 'backup_database', side_effect=mutate_artifact), \
                    redirect_stdout(output):
                exit_code = restore.main(root)

        report = json.loads(output.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(report['result'], 'FAIL')
        self.assertTrue(report['files_match'])
        self.assertFalse(report['source_unchanged'])

    def test_restore_detects_new_database_added_during_synthetic_backup(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / 'artifacts' / 'tracking.sqlite3'
            database.parent.mkdir()
            with sqlite3.connect(database) as connection:
                connection.execute('CREATE TABLE synthetic_runs (run_id text PRIMARY KEY)')
                connection.execute('INSERT INTO synthetic_runs VALUES (?)', ('run-a',))
            original_backup = restore.backup_database

            def add_synthetic_source(source, target):
                original_backup(source, target)
                late_database = root / 'mlruns' / 'late.sqlite3'
                late_database.parent.mkdir()
                with sqlite3.connect(late_database) as connection:
                    connection.execute('CREATE TABLE late_runs (run_id text PRIMARY KEY)')
                    connection.execute('INSERT INTO late_runs VALUES (?)', ('late-run',))

            output = io.StringIO()
            with patch.object(restore, 'backup_database', side_effect=add_synthetic_source), \
                    redirect_stdout(output):
                exit_code = restore.main(root)

        report = json.loads(output.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(report['result'], 'FAIL')
        self.assertFalse(report['source_unchanged'])

    def test_restore_detects_database_removed_during_synthetic_backup(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / 'artifacts' / 'tracking.sqlite3'
            database.parent.mkdir()
            with sqlite3.connect(database) as connection:
                connection.execute('CREATE TABLE synthetic_runs (run_id text PRIMARY KEY)')
                connection.execute('INSERT INTO synthetic_runs VALUES (?)', ('run-a',))
            original_backup = restore.backup_database

            def remove_synthetic_source(source, target):
                original_backup(source, target)
                source.unlink()

            output = io.StringIO()
            with patch.object(restore, 'backup_database', side_effect=remove_synthetic_source), \
                    redirect_stdout(output):
                exit_code = restore.main(root)

        report = json.loads(output.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(report['result'], 'FAIL')
        self.assertFalse(report['sqlite_source_paths_unchanged'])
        self.assertFalse(report['source_unchanged'])


if __name__ == '__main__':
    unittest.main()
