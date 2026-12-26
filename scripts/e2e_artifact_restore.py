"""Snapshot and restore DataForge model/MLflow files without changing source state."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import tarfile
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import quote


ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT_DIRS = ('artifacts', 'mlruns')


def _read_only_uri(path: Path) -> str:
    return f'file:{quote(str(path.resolve()), safe="/")}?mode=ro'


def _snapshot_files(root: Path) -> Iterator[Path]:
    root = Path(root).resolve()
    for directory in SNAPSHOT_DIRS:
        base = root / directory
        if base.is_symlink():
            raise RuntimeError(f'snapshot_symlink_not_allowed:{directory}')
        if not base.exists():
            continue
        for path in sorted(base.rglob('*')):
            if path.is_symlink():
                relative = path.relative_to(root).as_posix()
                raise RuntimeError(f'snapshot_symlink_not_allowed:{relative}')
            if path.is_file():
                yield path


def files_under(root: Path) -> dict[str, str]:
    inventory = {}
    root = Path(root).resolve()
    for path in _snapshot_files(root):
        if path.suffix.lower() not in {'.db', '.sqlite', '.sqlite3'}:
            inventory[path.relative_to(root).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return inventory


def database_snapshot(path: Path) -> tuple[dict[str, int], str]:
    """Read table counts and a content fingerprint from one SQLite snapshot."""
    try:
        with sqlite3.connect(_read_only_uri(path), uri=True) as connection:
            connection.execute('BEGIN')
            integrity = connection.execute('PRAGMA integrity_check').fetchone()[0]
            if integrity != 'ok':
                raise RuntimeError(f'sqlite_integrity_failed:{path.name}')
            names = [row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            counts = {}
            for name in names:
                quoted_name = '"' + name.replace('"', '""') + '"'
                counts[name] = connection.execute(
                    f'SELECT count(*) FROM {quoted_name}').fetchone()[0]
            digest = hashlib.sha256()
            for statement in connection.iterdump():
                digest.update(statement.encode('utf-8'))
                digest.update(b'\n')
            return counts, digest.hexdigest()
    except sqlite3.DatabaseError as error:
        raise RuntimeError(f'sqlite_integrity_failed:{path.name}') from error


def database_tables(path: Path) -> dict[str, int]:
    return database_snapshot(path)[0]


def database_digest(path: Path) -> str:
    """Fingerprint SQLite schema and rows without exposing their contents."""
    return database_snapshot(path)[1]


def backup_database(source: Path, target: Path) -> None:
    """Copy a SQLite database with a read-only source connection."""
    with sqlite3.connect(_read_only_uri(source), uri=True) as source_conn, \
            sqlite3.connect(target) as target_conn:
        source_conn.backup(target_conn)


def _database_paths(root: Path) -> list[Path]:
    return [path for path in _snapshot_files(root)
            if path.suffix.lower() in {'.db', '.sqlite', '.sqlite3'}]


def main(root: Path = ROOT) -> int:
    root = Path(root).resolve()
    total_started = time.perf_counter()
    source_files_before = files_under(root)
    db_paths = _database_paths(root)
    source_snapshots = {
        source.relative_to(root).as_posix(): database_snapshot(source)
        for source in db_paths
    }
    source_db_counts = {relative: snapshot[0]
                        for relative, snapshot in source_snapshots.items()}
    source_db_digests = {relative: snapshot[1]
                         for relative, snapshot in source_snapshots.items()}
    restored_db_digests = {}
    restore_targets_found = bool(source_files_before or db_paths)
    with tempfile.TemporaryDirectory(prefix='dataforge-artifact-restore-') as temporary:
        temp = Path(temporary)
        archive = temp / 'files.tar.gz'
        snapshot_started = time.perf_counter()
        with tarfile.open(archive, 'w:gz') as bundle:
            for path in _snapshot_files(root):
                if path.suffix.lower() not in {'.db', '.sqlite', '.sqlite3'}:
                    bundle.add(path, arcname=path.relative_to(root))
        snapshot_ms = round((time.perf_counter() - snapshot_started) * 1000, 1)
        restored = temp / 'restore'
        restored.mkdir()
        restore_started = time.perf_counter()
        with tarfile.open(archive, 'r:gz') as bundle:
            bundle.extractall(restored, filter='data')
        files_match = source_files_before == files_under(restored)
        restored_db_counts = {}
        for source in db_paths:
            relative = source.relative_to(root)
            target = temp / 'databases' / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            backup_database(source, target)
            restored_counts, restored_digest = database_snapshot(target)
            restored_db_counts[relative.as_posix()] = restored_counts
            restored_db_digests[relative.as_posix()] = restored_digest
        restore_verify_ms = round((time.perf_counter() - restore_started) * 1000, 1)
        sqlite_table_counts_match = source_db_counts == restored_db_counts
        sqlite_content_hashes_match = source_db_digests == restored_db_digests
        source_files_unchanged = source_files_before == files_under(root)
        db_paths_after = _database_paths(root)
        sqlite_source_paths_unchanged = db_paths == db_paths_after
        source_db_digests_after = ({
            source.relative_to(root).as_posix(): database_digest(source)
            for source in db_paths_after
        } if sqlite_source_paths_unchanged else {})
        source_unchanged = (source_files_unchanged and sqlite_source_paths_unchanged and
                            source_db_digests == source_db_digests_after)
        result = {'result': 'PASS' if (restore_targets_found and files_match and sqlite_table_counts_match and
                                       sqlite_content_hashes_match and source_unchanged) else 'FAIL',
                  'restore_targets_found': restore_targets_found,
                  'files_snapshotted': len(source_files_before), 'files_match': files_match,
                  'sqlite_databases': len(db_paths),
                  'sqlite_table_counts_match': sqlite_table_counts_match,
                  'sqlite_content_hashes_match': sqlite_content_hashes_match,
                  'sqlite_source_paths_unchanged': sqlite_source_paths_unchanged,
                  'sqlite_tables': sum(len(item) for item in source_db_counts.values()),
                  'snapshot_ms': snapshot_ms, 'restore_and_verify_ms': restore_verify_ms,
                  'total_ms': round((time.perf_counter() - total_started) * 1000, 1),
                  'source_unchanged': source_unchanged}
        print(json.dumps(result))
        return 0 if result['result'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
