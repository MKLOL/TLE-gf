"""Back up TLE's two state databases. Keep the latest 14 verified pairs.

Run from the deployment root. Snapshots are SQLite-consistent per database
and published as a pair. --verify-only restores the latest pair to scratch
space and checks it without reading or replacing any live database.
"""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import tempfile
import time

DATABASES = {'user.db': 'user_handle', 'blitz.db': 'blitz_matches'}
MANIFEST = 'tle-snapshot-v1.json'
NAME = re.compile(r'tle-gf-[0-9]{8}T[0-9]{12}Z')
KEEP = 14


def private_directory(path):
    path.mkdir(mode=0o700, exist_ok=True)
    if path.is_symlink() or not path.is_dir() or path.stat().st_uid != os.geteuid():
        raise PermissionError
    path.chmod(0o700)


def digest(path):
    value = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            value.update(chunk)
    return value.hexdigest()


def validate(path):
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
        if db.execute('PRAGMA integrity_check').fetchone() != ('ok',):
            raise ValueError('Database did not pass integrity check')
        # An empty SQLite file can pass integrity_check.
        db.execute(f'SELECT 1 FROM {DATABASES[path.name]} LIMIT 1').fetchone()


def copy_live(source, dest):
    if source.is_symlink() or not source.is_file():
        raise ValueError('Missing source database')
    deadline = time.monotonic() + 120

    def progress(status, remaining, total):
        if time.monotonic() > deadline:
            raise TimeoutError

    # Do not use immutable=1 on the live file: it may have committed WAL data.
    with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as live:
        with closing(sqlite3.connect(dest)) as out:
            live.backup(out, pages=256, progress=progress, sleep=0.1)
            out.execute('PRAGMA journal_mode=DELETE')
    validate(dest)


def snapshots(root):
    return sorted(p for p in root.iterdir() if NAME.fullmatch(p.name)
                  and not p.is_symlink() and p.is_dir())


def owned(path):
    files = list(path.iterdir())
    if {p.name for p in files} != set(DATABASES) | {MANIFEST}:
        return False
    if any(p.is_symlink() or not p.is_file() for p in files):
        return False
    try:
        hashes = json.loads((path / MANIFEST).read_text())
        return (isinstance(hashes, dict) and set(hashes) == set(DATABASES)
                and all(re.fullmatch('[0-9a-f]{64}', value) for value in hashes.values()))
    except (ValueError, TypeError, OSError):
        return False


def publish(root):
    name = datetime.now(timezone.utc).strftime('tle-gf-%Y%m%dT%H%M%S%fZ')
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        stage = Path(tmp)
        hashes = {}
        for file in DATABASES:
            copy_live(Path.cwd() / 'data' / 'db' / file, stage / file)
            hashes[file] = digest(stage / file)
        (stage / MANIFEST).write_text(json.dumps(hashes))
        if not owned(stage):
            raise ValueError('Unexpected snapshot contents')
        stage.rename(root / name)
    for old in [p for p in snapshots(root) if owned(p)][:-KEEP]:
        for file in (*DATABASES, MANIFEST):
            (old / file).unlink()
        old.rmdir()


def verify_latest(root):
    completed = snapshots(root)
    if not completed or not owned(completed[-1]):
        raise ValueError('No complete snapshot')
    latest = completed[-1]
    hashes = json.loads((latest / MANIFEST).read_text())
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        for file in DATABASES:
            restored = Path(tmp) / file
            shutil.copyfile(latest / file, restored)
            if digest(restored) != hashes[file]:
                raise ValueError('Snapshot checksum mismatch')
            validate(restored)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--verify-only', action='store_true')
    args = parser.parse_args()
    os.umask(0o077)
    root = Path.cwd() / '.service' / 'backups'
    private_directory(root.parent)
    private_directory(root)
    lock = os.open(root, os.O_DIRECTORY | os.O_RDONLY)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.verify_only:
            verify_latest(root)
            print('TLE snapshot restore verified')
        else:
            publish(root)
            print('TLE snapshot pair verified and published')
    finally:
        os.close(lock)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        # Never put database contents or integrity diagnostics in the journal.
        print(f'TLE snapshot failed ({type(error).__name__})', file=sys.stderr)
        sys.exit(1)
