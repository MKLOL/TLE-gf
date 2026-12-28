"""Build image metadata from real commits. Exercise the runtime with no Git."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest

from tle.cogs.meta import git_history
from tle.util import git_state


GENERATOR = Path(__file__).resolve().parents[1] / 'deploy' / 'release_metadata.py'


def git(*args):
    return subprocess.check_output(['git', *args], encoding='utf-8').strip()


def commit(title):
    git('commit', '-q', '--allow-empty', '-m', title)
    return git('rev-parse', 'HEAD')


def generate(sha, *, check=True):
    return subprocess.run(
        [sys.executable, '-I', str(GENERATOR), sha], capture_output=True,
        text=True, check=check, timeout=20)


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv('TLE_RELEASE_FILE', raising=False)
    monkeypatch.delenv('TLE_RUNNING_REVISION', raising=False)
    monkeypatch.setenv('GIT_CONFIG_NOSYSTEM', '1')
    monkeypatch.setenv('HOME', str(tmp_path))
    git('init', '-q')
    git('symbolic-ref', 'HEAD', 'refs/heads/café')
    git('config', 'user.name', 'Test')
    git('config', 'user.email', 'test@example.org')
    git('config', 'commit.gpgSign', 'false')
    git('config', 'core.hooksPath', '/dev/null')
    return commit('Start')


def use_release(tmp_path, monkeypatch, revision):
    path = tmp_path / 'release.json'
    path.write_text(generate(revision).stdout)
    monkeypatch.setenv('TLE_RELEASE_FILE', str(path))
    monkeypatch.setenv('TLE_RUNNING_REVISION', revision)
    return path


def test_image_history_and_merged_fixes_require_no_git(repo, tmp_path, monkeypatch):
    git('checkout', '-qb', 'topic')
    side = commit('Merged fix')
    git('checkout', '-q', 'café')
    commit('Parallel work')
    git('merge', '--no-ff', '-qm', 'Merge topic', 'topic')
    commit('Extra commit')
    head = commit('Update nifeshe’s scores ⭐')
    native_history = git_history()
    assert 'café' in native_history and '⭐' in native_history
    assert side not in git('rev-list', '--first-parent', head).splitlines()
    path = use_release(tmp_path, monkeypatch, head)
    assert len(json.loads(path.read_text())['history'].splitlines()) == 5
    future = commit('Not in the running image')
    monkeypatch.setenv('PATH', '')
    assert git_history() == native_history
    assert git_state.current_head() == head
    for sha in (head, repo, side, side[:7], side[:8].upper()):
        assert git_state.commit_is_deployed(sha, head)
    for sha in (future, side[:6], 'HEAD', '0' * 40):
        assert not git_state.commit_is_deployed(sha, head)
    assert not git_state.commit_is_deployed(side, future)


def test_fallback_uses_its_own_history(repo, tmp_path, monkeypatch):
    failed = commit('This failed')
    use_release(tmp_path, monkeypatch, repo)
    assert git_state.current_head() == repo
    assert 'Branch:\n  HEAD' in git_history()
    assert 'This failed' not in git_history()
    assert not git_state.commit_is_deployed(failed, repo)
    assert git_state.commit_is_deployed(repo, repo)


@pytest.mark.parametrize('invalid', ['missing', 'bad_json', 'wrong_sha', 'edited', 'empty_env'])
def test_bad_metadata_never_falls_back_to_checkout(repo, tmp_path, monkeypatch, invalid):
    path = use_release(tmp_path, monkeypatch, repo)
    if invalid == 'missing':
        path.unlink()
    elif invalid == 'bad_json':
        path.write_text('{')
    elif invalid == 'wrong_sha':
        monkeypatch.setenv('TLE_RUNNING_REVISION', '1' * 40)
    elif invalid == 'edited':
        path.write_text(path.read_text().replace('Start', 'Changed'))
    else:
        monkeypatch.setenv('TLE_RELEASE_FILE', '')
    assert git_state.current_head() is None
    assert not git_state.commit_is_deployed(repo, repo)
    assert git_history() == 'Fetching git info failed'


def test_ambiguous_short_revision_cannot_release_a_notification(repo, tmp_path, monkeypatch):
    path = use_release(tmp_path, monkeypatch, repo)
    data = json.loads(path.read_text())
    data.pop('checksum')
    # Simulate Git lengthening an abbreviation due to a blob outside the
    # reachable commit list. A prefix match on commits alone would be wrong.
    data['minimum'][repo] = 8
    data['history'] = repo[:8] + ' Start'
    data['checksum'] = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
    path.write_text(json.dumps(data))
    assert not git_state.commit_is_deployed(repo[:7], repo)
    assert git_state.commit_is_deployed(repo[:8], repo)


def test_generator_refuses_symbolic_revisions_and_shallow_history(repo, tmp_path, monkeypatch):
    assert generate('HEAD', check=False).returncode != 0
    head = commit('New tip')
    git('clone', '-q', '--depth=1', tmp_path.as_uri(), 'shallow')
    monkeypatch.chdir(tmp_path / 'shallow')
    result = generate(head, check=False)
    assert result.returncode != 0
    assert 'complete Git history' in result.stderr
    assert not result.stdout
