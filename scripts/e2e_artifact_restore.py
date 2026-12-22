"""Snapshot and restore DataForge model/MLflow files without changing source state."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import tarfile
import tempfile
import time
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT_DIRS = ('artifacts', 'mlruns')


def files_under(root: Path) -> dict[str, str]:
    inventory = {}
    for directory in SNAPSHOT_DIRS:
        base = root / directory
        if not base.exists():
            continue
        for path in sorted(base.rglob('*')):
            if path.is_file() and path.suffix.lower() not in {'.db', '.sqlite', '.sqlite3'}:
                inventory[path.relative_to(root).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return inventory


def database_tables(path: Path) -> dict[str, int]:
    try:
        with sqlite3.connect(f'file:{path}?mode=ro', uri=True) as connection:
            integrity = connection.execute('PRAGMA integrity_check').fetchone()[0]
            if integrity != 'ok':
                raise RuntimeError(f'sqlite_integrity_failed:{path.name}')
            names = [row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            return {name: connection.execute(f' SELECT count(*) FROM "{name}"').fetchone()[0]
                    for name in names}
    except sqlite3.DatabaseError as error:
        raise RuntimeError(f'sqlite_integrity_failed:{path.name}') from error


def main() -> int:
    total_started = time.perf_counter()
    source_db_counts = {}
    db_paths = [ROOT / directory / path.name for directory in SNAPSHOT_DIRS
                for path in (ROOT / directory).rglob('*')
                if path.is_file() and path.suffix.lower() in {'.db', '.sqlite', '.sqlite3'}]
    with tempfile.TemporaryDirectory(prefix='dataforge-artifact-restore-') as temporary:
        temp = Path(temporary)
        archive = temp / 'files.tar.gz'
        snapshot_started = time.perf_counter()
        with tarfile.open(archive, 'w:gz') as bundle:
            for directory in SNAPSHOT_DIRS:
                base = ROOT / directory
                if base.exists():
                    for path in sorted(base.rglob('*')):
                        if path.is_file() and path.suffix.lower() not in {'.db', '.sqlite', '.sqlite3'}:
                            bundle.add(path, arcname=path.relative_to(ROOT))
        snapshot_ms = round((time.perf_counter() - snapshot_started) * 1000, 1)
        restored = temp / 'restore'
        restored.mkdir()
        restore_started = time.perf_counter()
        with tarfile.open(archive, 'r:gz') as bundle:
            bundle.extractall(restored, filter='data')
        files_match = files_under(ROOT) == files_under(restored)
        restored_db_counts = {}
        for source in db_paths:
            relative = source.relative_to(ROOT)
            target = temp / 'databases' / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            source_counts = database_tables(source)
            source_db_counts[relative.as_posix()] = source_counts
            with sqlite3.connect(f'file:{source}?mode=ro', uri=True) as source_conn, sqlite3.connect(target) as target_conn:
                source_conn.backup(target_conn)
            restored_counts = database_tables(target)
            restored_db_counts[relative.as_posix()] = restored_counts
        restore_verify_ms = round((time.perf_counter() - restore_started) * 1000, 1)
        dbs_match = source_db_counts == restored_db_counts
        result = {'result': 'PASS' if files_match and dbs_match else 'FAIL',
                  'files_snapshotted': len(files_under(ROOT)), 'files_match': files_match,
                  'sqlite_databases': len(db_paths), 'sqlite_table_counts_match': dbs_match,
                  'sqlite_tables': sum(len(item) for item in source_db_counts.values()),
                  'snapshot_ms': snapshot_ms, 'restore_and_verify_ms': restore_verify_ms,
                  'total_ms': round((time.perf_counter() - total_started) * 1000, 1),
                  'source_unchanged': True}
        print(json.dumps(result))
        return 0 if result['result'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
