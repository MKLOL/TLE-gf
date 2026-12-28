"""Exercise the installed form of the snapshot tool against live SQLite files."""
from contextlib import closing
from pathlib import Path
import shutil
import sqlite3
import stat
import subprocess
import sys

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / 'deploy' / 'snapshot.py'
FILES = {'user.db': 'user_handle', 'blitz.db': 'blitz_matches'}


def run(root, *args, ok=True):
    result = subprocess.run(
        [sys.executable, '-I', '.service/snapshot.py', *args], cwd=root,
        text=True, capture_output=True, timeout=10)
    assert (result.returncode == 0) == ok, result.stderr
    assert 'private-row' not in result.stdout + result.stderr
    return result


def snapshots(root):
    return sorted((root / '.service/backups').glob('tle-gf-*'))


def mode(path):
    return stat.S_IMODE(path.stat().st_mode)


@pytest.fixture
def root(tmp_path):
    # URI metacharacters must be escaped in read-only SQLite paths.
    path = tmp_path / 'bot #1?'
    (path / 'data/db').mkdir(parents=True)
    (path / '.service/backups').mkdir(parents=True)
    (path / '.service/backups').chmod(0o755)
    shutil.copyfile(SCRIPT, path / '.service/snapshot.py')
    for file, table in FILES.items():
        with closing(sqlite3.connect(path / 'data/db' / file)) as db:
            db.execute(f'CREATE TABLE {table} (name TEXT)')
            db.execute(f"INSERT INTO {table} VALUES ('private-row')")
            db.commit()
    return path


def test_published_pair_includes_committed_wal_only_and_is_private(root):
    with closing(sqlite3.connect(root / 'data/db/blitz.db')) as db:
        db.execute('PRAGMA journal_mode=WAL')
        db.execute("INSERT INTO blitz_matches VALUES ('committed')")
        db.commit()
        db.execute("INSERT INTO blitz_matches VALUES ('in progress')")
        run(root)
        assert db.in_transaction
        assert db.execute('SELECT count(*) FROM blitz_matches').fetchone() == (3,)
    pair, = snapshots(root)
    assert mode(root / '.service') == mode(pair.parent) == mode(pair) == 0o700
    assert {p.name for p in pair.iterdir()} == {*FILES, 'tle-snapshot-v1.json'}
    assert all(mode(p) == 0o600 for p in pair.iterdir())
    with closing(sqlite3.connect(pair / 'blitz.db')) as snap:
        assert snap.execute('SELECT name FROM blitz_matches ORDER BY rowid').fetchall() == [
            ('private-row',), ('committed',)]
    # Verify-only must work even if the live databases are absent.
    (root / 'data').rename(root / 'unavailable')
    run(root, '--verify-only')
    assert list(pair.parent.iterdir()) == [pair]
    assert not (root / 'data').exists()


@pytest.mark.parametrize('bad', ['missing', 'empty', 'corrupt', 'wrong_schema'])
def test_incomplete_or_invalid_snapshot_never_publishes_or_rotates(root, bad):
    run(root)
    previous, = snapshots(root)
    original = {p.name: p.read_bytes() for p in previous.iterdir()}
    file = root / 'data/db/blitz.db'
    file.unlink()
    if bad == 'empty':
        file.touch()
    if bad == 'corrupt':
        file.write_text('private-row')
    if bad == 'wrong_schema':
        with closing(sqlite3.connect(file)) as db:
            db.execute('CREATE TABLE unrelated(x)')
    run(root, ok=False)
    assert file.exists() == (bad != 'missing')
    assert list(previous.parent.iterdir()) == [previous]
    assert original == {p.name: p.read_bytes() for p in previous.iterdir()}


def test_verification_rejects_corrupt_newest_snapshot_without_falling_back(root):
    run(root, '--verify-only', ok=False)
    run(root)
    run(root)
    latest = snapshots(root)[-1]
    with closing(sqlite3.connect(latest / 'user.db')) as db:
        db.execute("UPDATE user_handle SET name='changed'")
        db.commit()
    run(root, '--verify-only', ok=False)
    assert len(snapshots(root)) == 2


def test_retention_ignores_unrelated_directories_and_symlinks(root):
    base = root / '.service/backups'
    unrelated = base / 'tle-gf-20000101T000000000000Z'
    unrelated.mkdir()
    for file in (*FILES, 'tle-snapshot-v1.json'):
        (unrelated / file).write_text('do not delete')
    link = base / 'tle-gf-20000102T000000000000Z'
    link.symlink_to(unrelated, target_is_directory=True)
    run(root)
    oldest = snapshots(root)[-1]
    for _ in range(14):
        run(root)
    assert len(snapshots(root)) == 16
    assert not oldest.exists()
    assert link.is_symlink() and (unrelated / 'user.db').read_text() == 'do not delete'
    run(root, '--verify-only')


def test_backup_path_must_not_follow_a_symlink(root, tmp_path):
    unexpected = tmp_path / 'outside'
    unexpected.mkdir()
    base = root / '.service/backups'
    base.rmdir()
    base.symlink_to(unexpected, target_is_directory=True)
    run(root, ok=False)
    assert not list(unexpected.iterdir())
