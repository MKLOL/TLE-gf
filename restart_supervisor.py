"""Supervise TLE updates and service starts from the last ready revision.

Load this file *before* updating. Only use the standard library: a candidate
can fail before Python can even import tle. Never reset a branch or user data.
"""
import contextlib
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import tempfile
import time

RESTART = 42
STARTUP_TIMEOUT = 300
MAX_ATTEMPTS = 12
SHA = re.compile(r'[0-9a-f]{40}')


def report(message):
    print(f'TLE restart: {message}', file=sys.stderr, flush=True)


def git(*args, timeout=20):
    # The supervisor may have inherited the live bot's environment. Never
    # forward its API keys or bot token to Git or its child processes.
    env = {k: os.environ[k] for k in ('HOME', 'PATH', 'SSH_AUTH_SOCK', 'SYSTEMROOT')
           if k in os.environ}
    env['GIT_TERMINAL_PROMPT'] = '0'
    return subprocess.run(['git', *args], env=env, check=True, stdout=subprocess.PIPE,
                          text=True, timeout=timeout).stdout.strip()


def clean_checkout():
    try:
        git('diff', '--quiet', 'HEAD', '--')
        return not git('ls-files', '--others', '--exclude-standard', '--', 'tle')
    except subprocess.CalledProcessError:
        return False


def candidates(good):
    """Only walk the new first-parent history, always keeping the known good build."""
    try:
        if not clean_checkout():
            report('Local changes detected. Serving the last ready revision separately.')
            return [good]
        git('fetch', '--no-tags', timeout=60)
        git('merge-base', '--is-ancestor', good, '@{upstream}')
        git('merge', '--ff-only', '--no-overwrite-ignore', '@{upstream}')
        head = git('rev-parse', 'HEAD')
        if head == good:
            return [good]
        git('merge-base', '--is-ancestor', good, head)
        commits = git('rev-list', '--first-parent', '--ancestry-path',
                      f'--max-count={MAX_ATTEMPTS - 1}', f'{good}..{head}').splitlines()
        if not commits or commits[0] != head:
            return [head, good]
        return commits + [good]
    except (OSError, subprocess.SubprocessError) as exc:
        report(f'Cannot safely update ({exc}). Keeping the running revision.')
        return [good]


@contextlib.contextmanager
def checkout(root, revision):
    """Leave the deployment branch at its tip. Run fallbacks in temporary worktrees."""
    if git('rev-parse', 'HEAD') == revision and clean_checkout():
        yield root
        return

    with tempfile.TemporaryDirectory(prefix='tle-rollback-') as tmp:
        tree = Path(tmp) / 'checkout'
        git('worktree', 'add', '--quiet', '--detach', str(tree), revision)
        try:
            for name in ('data', 'logs'):
                (root / name).mkdir(exist_ok=True, mode=0o700)
                (tree / name).symlink_to(root / name, target_is_directory=True)
            yield tree
        finally:
            # Only remove the disposable worktree created above. The data/log
            # symlinks must never be traversed or their destinations deleted.
            try:
                git('worktree', 'remove', '--force', str(tree), timeout=5)
            except (OSError, subprocess.SubprocessError) as exc:
                report(f'Could not clear worktree registration ({exc})')


def stop_child(child):
    # The bot can exit via os._exit(42) with a decoder still running.
    with contextlib.suppress(ProcessLookupError):
        os.killpg(child.pid, signal.SIGTERM)
    try:
        child.wait(timeout=8)
    except subprocess.TimeoutExpired:
        pass
    with contextlib.suppress(ProcessLookupError):
        os.killpg(child.pid, signal.SIGKILL)
    child.wait()


def record_revision(state, revision):
    state.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.NamedTemporaryFile(dir=state.parent, mode='w', delete=False) as temp:
        temp.write(revision + '\n')
    os.replace(temp.name, state)


def run_child(command, tree, env, ready, timeout, state):
    child = subprocess.Popen(command, cwd=tree, env=env, start_new_session=True)
    try:
        deadline = time.monotonic() + timeout
        while not ready.exists() and child.poll() is None:
            if time.monotonic() >= deadline:
                report('Timed out waiting for initialization.')
                return False, 1
            time.sleep(0.2)
        # Recheck after exit to handle a child that became ready and exited
        # between polls. A post-ready crash is not a failed deployment.
        healthy = ready.exists()
        if healthy:
            revision = env['TLE_RUNNING_REVISION']
            report(f'Ready on {revision}')
            try:
                record_revision(state, revision)
            except OSError as exc:
                report(f'Could not persist ready revision ({exc})')
        return healthy, child.wait()
    finally:
        stop_child(child)


def bot_command(root):
    # Only the bot receives the service's private environment. Read it again
    # on every restart, including when the code is in a fallback worktree.
    config = root / 'environment'
    if not config.exists():
        return [sys.executable, '-m', 'tle']
    if not config.is_file() or stat.S_IMODE(config.stat().st_mode) not in (0o400, 0o600):
        raise PermissionError(f'Expected a private environment file (chmod 600 {config})')
    return ['bash', '-c', 'set -a; source "$1" || exit 1; set +a; exec "$2" -m tle',
            'tle', str(config), sys.executable]


def launch(root, revision, failed, state, timeout):
    with checkout(root, revision) as tree, tempfile.TemporaryDirectory() as tmp:
        ready = Path(tmp) / 'ready'
        env = dict(os.environ, TLE_READY_FILE=str(ready),
                   TLE_FAILED_REVISIONS=','.join(failed), TLE_RUNNING_REVISION=revision)
        return run_child(bot_command(root), tree, env, ready, timeout, state)


def supervise(good=None, timeout=STARTUP_TIMEOUT):
    root = Path.cwd()
    state = root / 'data' / 'misc' / 'last-ready-revision'
    baseline = state.with_name('restart-baseline')
    if good is None:
        saved = state if state.exists() else baseline
        good = saved.read_text().strip() if saved.exists() else git('rev-parse', 'HEAD')
    if not SHA.fullmatch(good):
        raise ValueError('Expected the full running SHA')
    if not state.exists() and not baseline.exists():
        # Preserve the tested install baseline even if the first update is
        # interrupted between fast-forwarding and receiving the ready signal.
        record_revision(baseline, good)
    while True:
        failed = []
        for revision in candidates(good):
            report(f'Trying {revision}')
            try:
                healthy, status = launch(root, revision, failed, state, timeout)
            except (OSError, subprocess.SubprocessError) as exc:
                report(f'Could not launch {revision} ({exc})')
                healthy, status = False, 1
            if healthy:
                if status != RESTART:
                    return status
                # A new, deliberate ;meta restart while serving a fallback
                # must pull the deployment branch, never the detached HEAD.
                good = revision
                break
            if status < 0 and -status in (signal.SIGINT, signal.SIGTERM):
                return 128 - status
            report(f'{revision} failed before readiness (exit {status}).')
            failed.append(revision)
        else:
            report('All candidates failed, including the previous working revision.')
            return 1


def shutdown(signum, frame):
    raise SystemExit(128 + signum)


if __name__ == '__main__':
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, shutdown)
    sys.exit(supervise(sys.argv[1] if len(sys.argv) > 1 else None))
