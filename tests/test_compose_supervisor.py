"""Exercise the host update loop without a real checkout, Docker or Discord."""
from io import StringIO
import json
import subprocess
from unittest.mock import Mock

import pytest

from deploy import compose_supervisor as supervisor
# The installed controller imports the sibling module by this name.
import compose_release as releases


GOOD = releases.Release('a' * 40, 'sha256:' + '1' * 64)
PARENT = releases.Release('b' * 40, 'sha256:' + '2' * 64)
TIP = releases.Release('c' * 40, 'sha256:' + '3' * 64)
KEY = 'd' * 32


@pytest.fixture
def controller(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for folder in ('.service', 'data', 'logs', 'extra/pillboard_exports'):
        (tmp_path / folder).mkdir(mode=0o700, parents=True)
    (tmp_path / 'environment').touch(mode=0o600)
    # Every test must explicitly substitute the host commands it expects.
    def unexpected(*args, **kwargs):
        pytest.fail(f'Unexpected host command: {args}')

    monkeypatch.setattr(releases, 'run', unexpected)
    monkeypatch.setattr(supervisor, 'run', unexpected)
    return supervisor.Controller('tle-rehearsal', 18081)


def test_first_boot_uses_prepared_image_until_readiness(controller, monkeypatch):
    monkeypatch.setattr(supervisor, 'git', Mock(return_value=GOOD.revision))
    prepare = Mock(return_value=GOOD)
    monkeypatch.setattr(controller.images, 'prepare', prepare)
    assert controller.boot() == (GOOD, GOOD)
    assert releases.Release.load(controller.bootstrap) == GOOD
    assert not controller.active.exists()
    assert controller.boot() == (GOOD, GOOD)
    prepare.assert_called_once_with(GOOD.revision)


def test_boot_prefers_last_ready_over_bootstrap_when_update_fails(controller, monkeypatch):
    GOOD.save(controller.bootstrap)
    PARENT.save(controller.active)
    update = Mock(side_effect=releases.PreparationError('test', TIP.revision))
    monkeypatch.setattr(supervisor, 'prepare_update', update)
    assert controller.boot() == (PARENT, PARENT)
    update.assert_called_once_with(controller.images, PARENT)


def test_same_commit_rebuilt_after_cache_eviction_starts_tested_image(controller, monkeypatch):
    GOOD.save(controller.active)
    rebuilt = releases.Release(GOOD.revision, 'sha256:' + '4' * 64)
    monkeypatch.setattr(supervisor, 'prepare_update', Mock(return_value=rebuilt))
    serve = Mock(return_value=(True, 0, None))
    monkeypatch.setattr(controller, 'serve', serve)
    assert controller.supervise() == 0
    serve.assert_called_once_with(rebuilt, [])


def test_invalid_or_indirect_request_is_ignored(tmp_path):
    path = tmp_path / 'request.json'
    for body in ('[' * 1024, '[]', '{"id": 1}', json.dumps({'id': KEY + '0'}),
                 json.dumps({'id': KEY}) + ' ' * 1024):
        path.write_text(body)
        assert supervisor.read_request(path) is None
    valid = tmp_path / 'other'
    path.rename(valid)
    valid.write_text(json.dumps({'id': KEY}))
    path.symlink_to(valid)
    assert supervisor.read_request(path) is None


@pytest.mark.parametrize('failure', ['tracked', 'untracked', 'fetch', 'diverged'])
def test_update_failure_does_not_merge_or_build(controller, monkeypatch, failure):
    def git(command, *args, **kwargs):
        if command == 'ls-files' and failure == 'untracked':
            return 'tle/untracked.py'
        if command == 'rev-parse':
            return TIP.revision
        if command == {'tracked': 'diff', 'fetch': 'fetch', 'diverged': 'merge-base'}.get(failure):
            raise subprocess.CalledProcessError(1, command)
        return ''

    commands = Mock(side_effect=git)
    prepare = Mock()
    monkeypatch.setattr(releases, 'git', commands)
    monkeypatch.setattr(controller.images, 'prepare', prepare)
    assert supervisor.answer(controller.private, KEY, controller, GOOD) is None
    assert json.loads((controller.private / 'response.json').read_text()) == {
        'id': KEY, 'status': 'failed', 'stage': 'fetch', 'revision': ''}
    invoked = [args[0] for args, kwargs in commands.call_args_list]
    assert 'merge' not in invoked
    if failure in ('tracked', 'untracked'):
        assert 'fetch' not in invoked
    prepare.assert_not_called()


@pytest.mark.parametrize('stage', ['build', 'test'])
def test_cached_image_must_match_revision_and_pass_smoke(controller, monkeypatch, stage):
    monkeypatch.setattr(releases, 'update', Mock(return_value=TIP.revision))
    label = PARENT.revision if stage == 'build' else TIP.revision
    monkeypatch.setattr(releases, 'output', Mock(return_value=f'{TIP.image} {label}'))
    smoke = Mock(side_effect=subprocess.CalledProcessError(1, 'smoke'))
    monkeypatch.setattr(controller.images, 'smoke', smoke)
    assert supervisor.answer(controller.private, KEY, controller, GOOD) is None
    assert json.loads((controller.private / 'response.json').read_text()) == {
        'id': KEY, 'status': 'failed', 'stage': stage, 'revision': TIP.revision}
    if stage == 'test':
        smoke.assert_called_once_with(TIP)
    else:
        smoke.assert_not_called()


def test_monitor_stages_each_request_once_and_keeps_live_release(controller, monkeypatch):
    monkeypatch.setattr(controller, "validate_compose", Mock())
    attempt = controller.private / 'attempt'
    attempt.mkdir()
    (attempt / 'ready').touch()
    (attempt / 'request.json').write_text(json.dumps({'id': KEY}))
    prepare = Mock(return_value=TIP)
    monkeypatch.setattr(supervisor, 'prepare_update', prepare)
    monkeypatch.setattr(supervisor, 'time', Mock(monotonic=Mock(return_value=0)))
    waiter = Mock(returncode=0, stdout=StringIO('42\n'))
    waiter.poll.side_effect = [None, None, 0]
    assert controller.monitor(attempt, GOOD, waiter) == (True, supervisor.RESTART, TIP)
    prepare.assert_called_once_with(controller.images, GOOD)
    assert json.loads((attempt / 'response.json').read_text()) == {
        'id': KEY, 'status': 'ready', 'revision': TIP.revision}
    assert releases.Release.load(controller.active) == GOOD
    assert (controller.root / 'data/misc/last-ready-revision').read_text().strip() == GOOD.revision


def test_slow_candidate_never_replaces_last_ready(controller, monkeypatch):
    GOOD.save(controller.active)
    clock = Mock(monotonic=Mock(side_effect=[0, supervisor.READY_TIMEOUT + 1]))
    monkeypatch.setattr(supervisor, 'time', clock)
    waiter = Mock()
    waiter.poll.return_value = None
    assert controller.monitor(controller.private, TIP, waiter) == (False, 1, None)
    assert releases.Release.load(controller.active) == GOOD


def test_retagged_container_is_removed_before_start(controller, monkeypatch):
    cid = 'e' * 64
    monkeypatch.setattr(controller, 'owned', Mock(return_value=cid))
    monkeypatch.setattr(supervisor, 'output', Mock(return_value=PARENT.image))
    run = Mock()
    monkeypatch.setattr(supervisor, 'run', run)
    with pytest.raises(ValueError, match='unexpected image'):
        with controller.running(controller.private, TIP, []):
            pytest.fail('Unexpected image was started')
    commands = [args[len(supervisor.DOCKER):] for args, kwargs in run.call_args_list]
    assert [command[0] for command in commands] == ['compose', 'stop', 'rm']
    assert commands[1][-1] == commands[2][-1] == cid


def test_unrelated_container_with_same_name_is_never_stopped(controller, monkeypatch):
    monkeypatch.setattr(supervisor, 'output', Mock(side_effect=['f' * 64, 'other/bot']))
    with pytest.raises(RuntimeError, match='another service'):
        controller.stop()


@pytest.mark.parametrize('parent_works', [True, False])
def test_staged_restart_recovers_to_first_working_ancestor(controller, monkeypatch, parent_works):
    GOOD.save(controller.bootstrap)
    chain = f'{TIP.revision}\n{PARENT.revision}'
    monkeypatch.setattr(releases, 'git', Mock(return_value=chain))
    prepare = Mock(return_value=PARENT)
    if not parent_works:
        prepare.side_effect = releases.PreparationError('build', PARENT.revision)
    monkeypatch.setattr(controller.images, 'prepare', prepare)
    attempts = []

    def serve(release, failed):
        attempts.append((release, list(failed)))
        if len(attempts) == 1:
            return True, supervisor.RESTART, TIP
        if release == TIP:
            return False, 1, None
        return True, 0, None

    monkeypatch.setattr(controller, 'serve', serve)
    assert controller.supervise() == 0
    prepare.assert_called_once_with(PARENT.revision, timeout=45)
    recovered = (PARENT, [TIP.revision]) if parent_works else (GOOD, [TIP.revision, PARENT.revision])
    assert attempts == [(GOOD, []), (TIP, []), recovered]


def test_failed_shutdown_cannot_start_a_second_bot(controller, monkeypatch):
    monkeypatch.setattr(controller, 'boot', Mock(return_value=(TIP, GOOD)))
    monkeypatch.setattr(supervisor, 'history', Mock(return_value=[TIP.revision, GOOD.revision]))
    serve = Mock(side_effect=RuntimeError('Could not confirm bot shutdown'))
    monkeypatch.setattr(controller, 'serve', serve)
    with pytest.raises(RuntimeError, match='shutdown'):
        controller.supervise()
    serve.assert_called_once_with(TIP, [])


@pytest.mark.parametrize('fault', ['environment', 'manifest', 'mount', 'config', 'record'])
def test_recheck_before_handoff_keeps_current_bot_on_host_failure(controller, monkeypatch, fault):
    controller.preflight()
    monkeypatch.setattr(supervisor, 'prepare_update', Mock(return_value=TIP))
    check = Mock()
    monkeypatch.setattr(controller, 'validate_compose', check)
    if fault == 'environment':
        (controller.root / 'environment').chmod(0o644)
    elif fault == 'manifest':
        controller.manifest = controller.private / 'missing.yaml'
    elif fault == 'mount':
        (controller.root / 'logs').rename(controller.root / 'old-logs')
    elif fault == 'config':
        check.side_effect = subprocess.CalledProcessError(1, 'compose')
    else:
        monkeypatch.setattr(releases.Release, 'save', Mock(side_effect=OSError('full')))
    assert supervisor.answer(controller.private, KEY, controller, GOOD) is None
    assert json.loads((controller.private / 'response.json').read_text()) == {
        'id': KEY, 'status': 'failed', 'stage': 'control', 'revision': ''}


@pytest.mark.parametrize('fault', ['active', 'mirror'])
def test_failed_ready_record_never_kills_healthy_bot(controller, monkeypatch, fault):
    (controller.private / 'ready').touch()
    failed = Mock(side_effect=OSError('full'))
    if fault == 'active':
        monkeypatch.setattr(releases.Release, 'save', failed)
    else:
        monkeypatch.setattr(supervisor, 'write_file', failed)
    waiter = Mock(returncode=0, stdout=StringIO('0\n'))
    waiter.poll.side_effect = [None, 0]
    monkeypatch.setattr(supervisor, 'time', Mock(monotonic=Mock(return_value=0)))
    assert controller.monitor(controller.private, GOOD, waiter) == (True, 0, None)
    failed.assert_called_once()
    if fault == 'mirror':
        assert releases.Release.load(controller.active) == GOOD
