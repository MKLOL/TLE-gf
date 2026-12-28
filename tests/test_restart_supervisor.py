"""Exercise the restart process with local Git history and a tiny offline bot."""
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys

import pytest


SUPERVISOR = Path(__file__).resolve().parents[1] / 'restart_supervisor.py'

BOT = r"""
import json
import os
from pathlib import Path
import subprocess
import time

ready = Path(os.environ['TLE_READY_FILE'])
assert not ready.exists(), 'reused a stale ready signal'
head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
assert os.environ['TLE_RUNNING_REVISION'] == head
history = Path('data/attempts')
with history.open('a') as stream:
    print(json.dumps([head, os.environ.get('TLE_FAILED_REVISIONS', '')]), file=stream)
with Path('logs/starts').open('a') as stream:
    print(head, file=stream)
mode = Path('mode').read_text()
if mode == 'crash' or Path('data/outage').exists():
    raise SystemExit(1)
if mode == 'hang':
    time.sleep(8)
ready.touch()
if mode == 'late-crash':
    raise SystemExit(17)
if mode == 'restart' and not Path('data/requested').exists():
    Path('data/requested').touch()
    # Simulate the next release landing while this process is online.
    source = Path(os.environ['TEST_UPSTREAM'])
    (source / 'mode').write_text('ok')
    subprocess.run(['git', 'commit', '-qm', 'next release', '--', 'mode'],
                   cwd=source, check=True)
    raise SystemExit(42)
"""


def git(cwd, *args):
    return subprocess.check_output(['git', *args], cwd=cwd, text=True).strip()


class Deployment:
    def __init__(self, root):
        self.source = root / 'upstream'
        self.checkout = root / 'deployment'
        git(root, 'init', '-q', str(self.source))
        git(self.source, 'symbolic-ref', 'HEAD', 'refs/heads/master')
        git(self.source, 'config', 'user.name', 'Test')
        git(self.source, 'config', 'user.email', 'test@example.org')
        (self.source / 'tle').mkdir()
        (self.source / 'tle/__init__.py').touch()
        (self.source / 'tle/__main__.py').write_text(BOT)
        (self.source / '.gitignore').write_text('/data/\n/logs/\n__pycache__/\n')
        self.release('old')
        self.good = self.release('ok')
        git(root, 'clone', '-q', str(self.source), str(self.checkout))
        for name in ('data', 'logs'):
            (self.checkout / name).mkdir()

    def release(self, mode):
        (self.source / 'mode').write_text(mode)
        git(self.source, 'add', '.')
        git(self.source, 'commit', '-q', '--allow-empty', '-m', mode)
        return git(self.source, 'rev-parse', 'HEAD')

    def restart(self, *, short_timeout=False):
        command = [sys.executable, '-I', str(SUPERVISOR), self.good]
        if short_timeout:
            command = [sys.executable, '-I', '-c',
                       'import runpy, sys; module = runpy.run_path(sys.argv[1]); '
                       'sys.exit(module["supervise"](sys.argv[2], timeout=2))',
                       str(SUPERVISOR), self.good]
        return subprocess.run(
            command, cwd=self.checkout,
            capture_output=True, text=True, timeout=20,
            env=dict(os.environ, TEST_UPSTREAM=str(self.source)))

    def assert_attempts(self, *revisions):
        rows = (self.checkout / 'data/attempts').read_text().splitlines()
        assert [json.loads(row) for row in rows] == list(revisions)
        starts = (self.checkout / 'logs/starts').read_text().splitlines()
        assert starts == [rev for rev, _ in revisions]

    def assert_checkout(self, head):
        assert git(self.checkout, 'symbolic-ref', 'HEAD') == 'refs/heads/master'
        assert git(self.checkout, 'rev-parse', 'HEAD') == head
        assert git(self.source, 'rev-parse', 'HEAD') == head
        assert not git(self.checkout, 'status', '--porcelain')
        assert len(git(self.checkout, 'worktree', 'list').splitlines()) == 1


@pytest.fixture
def deployment(tmp_path, monkeypatch):
    for key in list(os.environ):
        if key.startswith(('GIT_', 'TLE_', 'PYTHON')) or key == 'BOT_TOKEN':
            monkeypatch.delenv(key)
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('GIT_CONFIG_NOSYSTEM', '1')
    monkeypatch.setenv('GIT_ALLOW_PROTOCOL', 'file')
    return Deployment(tmp_path)


def test_starts_new_tip_without_an_alert(deployment):
    tip = deployment.release('ok')
    result = deployment.restart()
    assert result.returncode == 0, result.stderr
    deployment.assert_attempts([tip, ''])
    deployment.assert_checkout(tip)


def test_walks_back_to_first_working_parent_and_shares_data_and_logs(
        deployment, tmp_path, monkeypatch):
    working = deployment.release('ok')
    bad = deployment.release('crash')
    tip = deployment.release('crash')
    # Record actual fetches while delegating every Git invocation to the real binary.
    wrapper = tmp_path / 'git'
    wrapper.write_text(
        '#!/bin/sh\n'
        'if [ "$1" = fetch ]; then\n'
        '  echo "${BOT_TOKEN-unset}" >> "$HOME/fetches"\n'
        'fi\n'
        f'exec {shlex.quote(shutil.which("git"))} "$@"\n')
    wrapper.chmod(0o700)
    monkeypatch.setenv('PATH', str(tmp_path) + os.pathsep + os.environ['PATH'])
    monkeypatch.setenv('BOT_TOKEN', 'fake-test-token')
    result = deployment.restart()
    assert result.returncode == 0, result.stderr
    assert (tmp_path / 'fetches').read_text().splitlines() == ['unset']
    deployment.assert_attempts([tip, ''], [bad, tip], [working, f'{tip},{bad}'])
    deployment.assert_checkout(tip)


def test_runtime_crash_after_ready_is_not_a_bad_release(deployment):
    tip = deployment.release('late-crash')
    result = deployment.restart()
    assert result.returncode == 17, result.stderr
    deployment.assert_attempts([tip, ''])
    deployment.assert_checkout(tip)


def test_stuck_boot_is_stopped_before_launching_fallback(deployment):
    tip = deployment.release('hang')
    result = deployment.restart(short_timeout=True)
    assert result.returncode == 0, result.stderr
    deployment.assert_attempts([tip, ''], [deployment.good, tip])
    deployment.assert_checkout(tip)


def test_new_restart_pulls_again_and_resets_the_failed_list(deployment):
    first = deployment.release('restart')
    tip = deployment.release('crash')
    result = deployment.restart()
    assert result.returncode == 0, result.stderr
    last = git(deployment.source, 'rev-parse', 'HEAD')
    assert last != tip
    deployment.assert_attempts([tip, ''], [first, tip], [last, ''])
    deployment.assert_checkout(last)


def test_preserves_dirty_checkout(deployment):
    tip = deployment.release('crash')
    tracked = deployment.checkout / 'mode'
    tracked.write_text('crash')
    untracked = deployment.checkout / 'notes'
    untracked.write_text('keep me')
    result = deployment.restart()
    assert result.returncode == 0, result.stderr
    deployment.assert_attempts([deployment.good, ''])
    assert tracked.read_text() == 'crash'
    assert untracked.read_text() == 'keep me'
    assert git(deployment.checkout, 'rev-parse', 'HEAD') == deployment.good
    assert git(deployment.checkout, 'symbolic-ref', 'HEAD') == 'refs/heads/master'
    assert git(deployment.source, 'rev-parse', 'HEAD') == tip


def test_stops_at_last_known_good_during_an_outage(deployment):
    tip = deployment.release('crash')
    (deployment.checkout / 'data/outage').touch()
    result = deployment.restart()
    assert result.returncode != 0, result.stderr
    deployment.assert_attempts([tip, ''], [deployment.good, tip])
    deployment.assert_checkout(tip)


def test_service_reboot_remembers_working_parent(deployment):
    good = deployment.release('ok')
    bad = deployment.release('crash')
    service = [sys.executable, '-I', str(SUPERVISOR)]
    for _ in range(2):
        result = subprocess.run(service, cwd=deployment.checkout,
                                capture_output=True, text=True, timeout=15)
        assert result.returncode == 0, result.stderr
        state = deployment.checkout / 'data/misc/last-ready-revision'
        assert state.read_text().strip() == good
        assert state.stat().st_mode & 0o077 == 0
    deployment.assert_attempts([bad, ''], [good, bad], [bad, ''], [good, bad])
    deployment.assert_checkout(bad)


def test_service_config_is_loaded_for_fallback(deployment):
    config = deployment.checkout / 'environment'
    config.write_text('BOT_TOKEN="fixture"\n')
    config.chmod(0o600)
    main = deployment.source / 'tle/__main__.py'
    main.write_text("import os\nassert os.environ['BOT_TOKEN'] == 'fixture'\n" + BOT)
    good = deployment.release('ok')
    tip = deployment.release('crash')
    result = deployment.restart()
    assert result.returncode == 0, result.stderr
    deployment.assert_attempts([tip, ''], [good, tip])
    config.chmod(0o644)
    result = deployment.restart()
    assert result.returncode != 0 and 'chmod 600' in result.stderr
    deployment.assert_attempts([tip, ''], [good, tip])


def test_first_failure_cannot_replace_recovery_baseline(deployment):
    tip = deployment.release('crash')
    (deployment.checkout / 'data/outage').touch()
    command = [sys.executable, '-I', str(SUPERVISOR)]
    result = subprocess.run(command, cwd=deployment.checkout, capture_output=True, timeout=15)
    assert result.returncode != 0
    (deployment.checkout / 'data/outage').unlink()
    result = subprocess.run(command, cwd=deployment.checkout, capture_output=True, timeout=15)
    assert result.returncode == 0, result.stderr
    deployment.assert_attempts([tip, ''], [deployment.good, tip], [tip, ''], [deployment.good, tip])


def test_does_not_visit_unrelated_first_parent_on_merge(deployment):
    source = deployment.source
    git(source, 'checkout', '-qb', 'side', 'HEAD~1')
    deployment.release('unrelated')
    git(source, 'merge', '--no-ff', '-s', 'ours', '-m', 'join', 'master')
    merged = git(source, 'rev-parse', 'HEAD')
    git(source, 'checkout', '-q', 'master')
    git(source, 'merge', '--ff-only', 'side')
    # Both the new tip and its first parent are outside the deployed line
    # before the merge. Only the merge itself may be tried as a fallback.
    tip = deployment.release('crash')
    (deployment.checkout / 'data/outage').touch()
    result = deployment.restart()
    assert result.returncode != 0, result.stderr
    deployment.assert_attempts([tip, ''], [merged, tip], [deployment.good, f'{tip},{merged}'])
