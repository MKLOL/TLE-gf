"""Systemd's stable, host-side TLE controller. Never run this inside the bot."""
import argparse
import contextlib
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import tempfile
import time
import traceback

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))  # Also works with the system interpreter's -I flag.
from compose_release import (
    DOCKER, ENV, Images, PreparationError, Release, git, history, output,
    prepare_update, report, run, write_file,
)

RESTART = 42
READY_TIMEOUT = 300
CATCH = (OSError, ValueError, subprocess.SubprocessError, PreparationError)


def read_request(path):
    try:
        # This is the only input from the container. It can request an update,
        # never supply a branch, command, image, host path, or Docker options.
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > 1024:
                return None
            data = json.loads(stream.read(1024))
        key = data.get('id') if isinstance(data, dict) else None
        return key if isinstance(key, str) and re.fullmatch('[0-9a-f]{32}', key) else None
    except (OSError, ValueError, RecursionError):
        return None


def answer(directory, key, controller, current):
    try:
        staged = prepare_update(controller.images, current)
        # The service may have been running for weeks. Recheck all mounts,
        # the installed manifest and the fallback record before authorizing exit.
        controller.preflight()
        controller.validate_compose(staged)
        current.save(controller.active)
        reply = dict(id=key, status='ready', revision=staged.revision)
    except PreparationError as exc:
        traceback.print_exc()
        staged = None
        reply = dict(id=key, status='failed', stage=exc.stage, revision=exc.revision)
    except (OSError, ValueError, subprocess.SubprocessError):
        traceback.print_exc()
        staged = None
        reply = dict(id=key, status='failed', stage='control', revision='')
    try:
        write_file(directory / 'response.json', json.dumps(reply))
    except OSError:
        # The bot will time out and alert the requesting channel. A full
        # filesystem or failed control mount must not interrupt service.
        traceback.print_exc()
        return None
    return staged


def stop_reader(proc):
    if proc is not None and proc.poll() is None:
        proc.terminate()
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.wait(timeout=1)
        if proc.poll() is None:
            proc.kill()
            proc.wait()


class Controller:
    def __init__(self, project, port):
        self.root = Path.cwd()
        self.project = project
        self.container = project + '-bot'
        self.listen = f'127.0.0.1:{port}' if project == 'tle-rehearsal' else f'0.0.0.0:{port}'
        self.images = Images(project)
        self.private = self.root / '.service'
        self.active = self.private / 'compose-ready.json'
        self.bootstrap = self.private / 'compose-bootstrap.json'
        # Only a source-tree controller may use the source-tree manifest.
        self.manifest = (HERE.parent if HERE.name == 'deploy' else HERE) / 'compose.yaml'

    def preflight(self):
        if not re.fullmatch(r'/[a-zA-Z0-9_./-]+', str(self.root)):
            raise ValueError('The service root must be an absolute simple path')
        private = self.private.lstat()
        if not stat.S_ISDIR(private.st_mode) or private.st_mode & 0o077:
            raise PermissionError('Expected a private .service directory')
        if not stat.S_ISREG(self.manifest.lstat().st_mode):
            raise ValueError('Missing installed Compose manifest')
        config = (self.root / 'environment').lstat()
        if (not stat.S_ISREG(config.st_mode) or config.st_uid != os.geteuid()
                or stat.S_IMODE(config.st_mode) not in (0o600, 0o400)):
            raise PermissionError('Expected a private environment file')
        for name in ('data', 'logs', 'extra/pillboard_exports'):
            folder = self.root / name
            if not folder.is_dir() or folder.resolve() != folder:
                raise ValueError(f'Missing or indirect runtime directory: {name}')

    def validate_compose(self, release):
        with tempfile.TemporaryDirectory(dir=self.private) as tmp:
            cmd = self.compose(Path(tmp), release, [], params=Path(tmp) / 'check.env')
            run(*cmd, 'config', '--quiet')

    def compose(self, directory, release, failed, *, params=None):
        # Never let the bot write this file or the Compose configuration.
        params = params or self.private / 'launch.env'
        write_file(params, '\n'.join([
            f'TLE_IMAGE={self.images.tag(release.revision)}',
            f'TLE_CONTAINER={self.container}', f'TLE_LISTEN={self.listen}',
            f'TLE_ROOT={self.root}', f'TLE_ATTEMPT={directory}',
            f'TLE_RUNNING_REVISION={release.revision}',
            'TLE_FAILED_REVISIONS=' + ','.join(failed), ''
        ]))
        return [*DOCKER, 'compose', '-p', self.project, '--env-file', str(params),
                '-f', str(self.manifest)]

    def owned(self):
        ids = output(*DOCKER, 'ps', '-aq', '--no-trunc',
                     '--filter', 'name=^/' + self.container + '$')
        if not ids:
            return None
        if not re.fullmatch('[0-9a-f]{64}', ids):
            raise RuntimeError('Ambiguous service container')
        owner = output(*DOCKER, 'inspect', '--format',
                       '{{index .Config.Labels "com.docker.compose.project"}}/'
                       '{{index .Config.Labels "com.docker.compose.service"}}', ids)
        if owner != self.project + '/bot':
            raise RuntimeError('Container name belongs to another service')
        return ids

    def stop(self):
        cid = self.owned()
        if cid:
            # Docker runs outside the systemd unit's process group. Stop and
            # remove the exact owned container before any fallback starts.
            run(*DOCKER, 'stop', '--time', '7', cid, timeout=11, stdout=subprocess.DEVNULL)
            run(*DOCKER, 'rm', cid, timeout=4, stdout=subprocess.DEVNULL)

    @contextlib.contextmanager
    def running(self, directory, release, failed):
        logs = waiter = None
        try:
            run(*self.compose(directory, release, failed), 'create', '--no-build',
                '--pull', 'never', 'bot', timeout=45)
            cid = self.owned()
            if not cid or output(*DOCKER, 'inspect', '--format', '{{.Image}}', cid) != release.image:
                raise ValueError('Refusing to launch an unexpected image')
            run(*DOCKER, 'start', cid, stdout=subprocess.DEVNULL)
            waiter = subprocess.Popen([*DOCKER, 'wait', cid], stdout=subprocess.PIPE,
                                      text=True, env=ENV)
            logs = subprocess.Popen([*DOCKER, 'logs', '--follow', cid], env=ENV)
            yield waiter
        finally:
            try:
                self.stop()
            except Exception as exc:
                # Never risk two simultaneous bots if Docker is unavailable.
                raise RuntimeError('Could not confirm bot shutdown') from exc
            finally:
                stop_reader(waiter)
                stop_reader(logs)

    def serve(self, release, failed):
        self.preflight()
        self.stop()
        with tempfile.TemporaryDirectory(dir=self.private, prefix='attempt-') as tmp:
            directory = Path(tmp)
            with self.running(directory, release, failed) as waiter:
                return self.monitor(directory, release, waiter)

    def monitor(self, directory, release, waiter):
        start = time.monotonic()
        ready = directory / 'ready'
        while not ready.is_file() and waiter.poll() is None:
            if time.monotonic() - start >= READY_TIMEOUT:
                report('Readiness timeout, stopping failed container')
                return False, 1, None
            time.sleep(0.25)
        healthy = ready.is_file()
        staged = seen = None
        if healthy:
            try:
                release.save(self.active)
            except OSError:
                report('Could not persist the ready image. Will retry before any handoff.')
            try:
                state = self.root / 'data' / 'misc'
                state.mkdir(mode=0o700, exist_ok=True)
                if state.resolve() != state:
                    raise OSError('Indirect runtime path')
                write_file(state / 'last-ready-revision', release.revision + '\n')
            except (OSError, RuntimeError):
                report('Could not mirror the ready revision in data/misc')
            report(f'Ready on {release.revision} in {time.monotonic()-start:.1f}s')
            while waiter.poll() is None:
                key = read_request(directory / 'request.json')
                if key and key != seen:
                    seen = key
                    staged = answer(directory, key, self, release)
                time.sleep(0.5)
        if waiter.returncode != 0:
            raise RuntimeError('Lost Docker exit monitor')
        return healthy, int(waiter.stdout.read().strip()), staged

    def boot(self):
        # The initial cutover uses a prebuilt and smoke-tested image. Later
        # systemd restarts also check upstream, falling back to local images.
        if self.active.exists():
            good = Release.load(self.active)
            try:
                return prepare_update(self.images, good), good
            except PreparationError:
                report('Boot update unavailable. Starting the last ready image.')
                return good, good
        if self.bootstrap.exists():
            good = Release.load(self.bootstrap)
        else:
            good = self.images.prepare(git('rev-parse', 'HEAD'))
            good.save(self.bootstrap)
        return good, good

    def supervise(self):
        self.preflight()
        candidate, good = self.boot()
        while True:
            failed = []
            for revision in history(candidate.revision, good.revision):
                report(f'Trying {revision}')
                try:
                    if revision == candidate.revision:
                        release = candidate
                    elif revision == good.revision:
                        release = good
                    else:
                        # Cached layers make code-only backsteps cheap. Reserve
                        # a bounded window for uncached intermediate revisions.
                        if time.monotonic() >= fallback_deadline:
                            continue
                        release = self.images.prepare(revision, timeout=45)
                    healthy, status, staged = self.serve(release, failed)
                except CATCH:
                    traceback.print_exc()
                    healthy, status, staged = False, 1, None
                if healthy:
                    if status == RESTART and staged:
                        candidate, good = staged, release
                        break
                    return status
                if not failed:
                    fallback_deadline = time.monotonic() + 120
                failed.append(revision)
                report(f'Failed before readiness: {revision} (status {status})')
            else:
                report('No release reached readiness')
                return 1


def shutdown(signum, _frame):
    raise SystemExit(128 + signum)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--project', choices=['tle-gf', 'tle-rehearsal'], default='tle-gf')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('action', choices=['prepare', 'run'])
    args = parser.parse_args()
    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, shutdown)
    controller = Controller(args.project, args.port)
    controller.preflight()
    with (controller.private / 'controller.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.action == 'prepare':
            baseline = controller.images.prepare(git('rev-parse', 'HEAD'))
            controller.validate_compose(baseline)
            baseline.save(controller.bootstrap)
            return 0
        return controller.supervise()


if __name__ == '__main__':
    sys.exit(main())
