"""Opt-in Linux staging exercise using a disposable Git remote and Compose project.

With a local tle-gf-pilot image, run
TLE_REHEARSAL_BASE=tle-gf-pilot:<sha> python3 -I tests/compose_rehearsal.py
as the deployment user. Only the controller and Compose definition come from
the checkout. All bot code, settings, state and Git history are fixtures.
"""
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time

SUPERVISOR = Path(__file__).resolve().parents[1] / 'deploy' / 'compose_supervisor.py'
PROJECT = 'tle-rehearsal'
DOCKER = ('sudo', '-n', '/usr/bin/docker')
LABEL = f'label=com.docker.compose.project={PROJECT}'

# Use the original controller in a separate interpreter. Observe actual build
# subprocesses so that even a completely cached rebuild would fail the test.
WRAPPER = """import sys
sys.path.insert(0, sys.argv.pop(1))
import compose_supervisor as supervisor


def record_builds(event, details):
    if event == "subprocess.Popen":
        args = details[1]
        if list(args[:4]) == [*supervisor.DOCKER, "build"]:
            with open(".service/builds", "a") as builds:
                print(args[args.index("--tag") + 1], file=builds)


sys.addaudithook(record_builds)
supervisor.READY_TIMEOUT = 4
sys.exit(supervisor.main())
"""

DOCKERFILE = """FROM {base}
WORKDIR /app
COPY --chown=1000:1000 tle/ tle/
COPY --chown=1000:1000 deploy/smoke.py deploy/smoke.py
COPY --chown=1000:1000 release.json mode ./
ARG TLE_REVISION
LABEL org.opencontainers.image.revision=$TLE_REVISION
USER 1000:1000
CMD ["python", "-m", "tle"]
"""

SMOKE = """import json, os
from pathlib import Path
assert json.loads(Path("release.json").read_text())["revision"] == os.environ["TLE_RUNNING_REVISION"]
assert not Path("/run/secrets/environment").exists()
"""

BOT = """import json, os, secrets, time
from pathlib import Path

assert os.environ["BOT_TOKEN"] == "fixture-only"
data = Path("data")
control = Path(os.environ["TLE_CONTROL_DIR"])
revision = os.environ["TLE_RUNNING_REVISION"]
instance = secrets.token_hex(16)


def send(path, **fields):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(fields))
    temp.replace(path)


def read(path):
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return {}


with (data / "boots").open("a") as boots:
    print(revision, file=boots)
mode = Path("mode").read_text()
if mode == "crash":
    raise SystemExit(1)
if mode == "hang":
    send(data / "hanging", revision=revision)
    time.sleep(3600)
    raise SystemExit(1)
Path(os.environ["TLE_READY_FILE"]).touch()
send(data / revision, instance=instance, failed=os.environ.get("TLE_FAILED_REVISIONS", ""))
while True:
    time.sleep(0.1)
    command = read(data / "command")
    if command.get("instance") != instance:
        continue
    (data / "command").unlink()
    if command["action"] == "kill":
        raise SystemExit(0)
    token = command["id"]
    send(control / "request.json", id=token)
    while True:
        reply = read(control / "response.json")
        if reply.get("id") == token:
            break
        time.sleep(0.1)
    send(data / token, instance=instance, reply=reply)
    if reply["status"] == "ready":
        raise SystemExit(42)
"""


def rehearse(root, base):
    origin, clone = root / 'origin', root / 'clone'
    data = clone / 'data'
    env = dict(PATH='/usr/bin:/bin', HOME=str(root), LANG='C.UTF-8',
               GIT_ALLOW_PROTOCOL='file', GIT_CONFIG_NOSYSTEM='1', GIT_TERMINAL_PROMPT='0')
    # The controller explicitly retains HOME when it filters its own subprocess environment.
    (root / '.gitconfig').write_text('[protocol]\n allow = never\n[protocol "file"]\n allow = always\n')
    deadline = time.monotonic() + 160
    tags = []

    def run(*args, cwd=root):
        return subprocess.check_output(args, cwd=cwd, env=env, text=True,
                                       timeout=min(10, max(0.1, deadline - time.monotonic()))).strip()

    def running_image():
        return run(*DOCKER, 'container', 'inspect', '--format', '{{.Image}}', PROJECT + '-bot')

    def commit(name, mode='ok'):
        dockerfile = DOCKERFILE.format(base=base)
        if mode == 'build-failure':
            dockerfile += 'COPY deliberately-missing /app/unused\n'
        (origin / 'Dockerfile').write_text(dockerfile)
        (origin / 'mode').write_text(mode)
        run('git', 'add', '.', cwd=origin)
        run('git', 'commit', '--allow-empty', '-qm', name, cwd=origin)
        revision = run('git', 'rev-parse', 'HEAD', cwd=origin)
        tags.append(f'{PROJECT}:{revision}')
        return revision

    def wait_for(key):
        path = data / key
        while not path.exists():
            if controller.poll() is not None:
                raise RuntimeError(f'Controller exited early with {controller.returncode}')
            if time.monotonic() >= deadline:
                raise TimeoutError(f'Timed out waiting for {key}')
            time.sleep(0.1)
        return json.loads(path.read_text())

    def command(bot, action='update'):
        token = secrets.token_hex(16)
        temp = data / 'next'
        temp.write_text(json.dumps(dict(id=token, action=action, instance=bot['instance'])))
        temp.replace(data / 'command')
        return token

    def update(bot, target, status='ready'):
        result = wait_for(command(bot))
        reply = result['reply']
        assert result['instance'] == bot['instance']
        assert (reply['status'], reply['revision']) == (status, target), reply
        return reply

    run(*DOCKER, 'image', 'inspect', '--format', '{{.Id}}', base)
    if (run(*DOCKER, 'ps', '-aq', '--filter', LABEL)
            or run(*DOCKER, 'ps', '-aq', '--filter', f'name=^/{PROJECT}-bot$')
            or run(*DOCKER, 'network', 'ls', '-q', '--filter', LABEL)):
        raise RuntimeError('Rehearsal project already exists, leaving it untouched')

    run('git', 'init', '-q', '-b', 'master', origin)
    run('git', 'config', 'user.name', 'Rehearsal', cwd=origin)
    run('git', 'config', 'user.email', 'fixture@example.invalid', cwd=origin)
    (origin / 'tle').mkdir()
    (origin / 'deploy').mkdir()
    (origin / 'tle/__init__.py').touch()
    (origin / 'tle/__main__.py').write_text(BOT)
    (origin / 'deploy/smoke.py').write_text(SMOKE)
    (origin / '.gitignore').write_text('data/\nlogs/\n.service/\nenvironment\nextra/pillboard_exports/\n')
    (origin / '.dockerignore').write_text('.git\ndata\nlogs\n.service\nenvironment\n')
    # Unique history also gives this run unique image tags.
    baseline = commit('baseline ' + secrets.token_hex(16))
    run('git', 'clone', '-q', '--no-local', origin, clone)
    for directory in ('.service', 'data', 'logs', 'extra/pillboard_exports'):
        (clone / directory).mkdir(parents=True, mode=0o700)
    (clone / 'environment').write_text('BOT_TOKEN=fixture-only\n')
    (clone / 'environment').chmod(0o600)
    controller = subprocess.Popen(
        [sys.executable, '-I', '-c', WRAPPER, SUPERVISOR.parent,
         '--project', PROJECT, '--port', '18081', 'run'],
        cwd=clone, env=env, start_new_session=True)
    try:
        live = wait_for(baseline)
        offline = root / 'offline'
        origin.rename(offline)
        try:
            assert update(live, '', 'failed')['stage'] == 'fetch'
        finally:
            offline.rename(origin)
        broken = commit('build failure', 'build-failure')
        assert update(live, broken, 'failed')['stage'] == 'build'
        parent = commit('healthy parent')
        first = commit('first startup failure', 'crash')
        second = commit('second startup failure', 'crash')
        update(live, second)
        print('PASS unavailable remote and failed build left the original bot serving update requests', flush=True)
        fallback = wait_for(parent)
        assert fallback['failed'] == f'{second},{first}', fallback
        assert (data / 'boots').read_text().splitlines() == [baseline, second, first, parent]
        assert run('git', 'rev-parse', 'HEAD', cwd=clone) == second
        print('PASS both startup failures recovered to the healthy parent without moving HEAD', flush=True)
        fixed = commit('startup fix')
        update(fallback, fixed)
        healthy = wait_for(fixed)
        assert healthy['failed'] == ''
        original = running_image()
        assert original == run(*DOCKER, 'image', 'inspect', '--format', '{{.Id}}', f'{PROJECT}:{fixed}')
        builds = clone / '.service/builds'
        before = builds.read_text().splitlines()
        (data / fixed).unlink()  # Wait for a *new* instance of the same known-good revision.
        hung = commit('hang before readiness', 'hang')
        update(healthy, hung)
        assert wait_for('hanging')['revision'] == hung
        recovered = wait_for(fixed)
        assert recovered['instance'] != healthy['instance'] and recovered['failed'] == hung
        assert (data / 'boots').read_text().splitlines()[-3:] == [fixed, hung, fixed]
        assert running_image() == original
        assert builds.read_text().splitlines() == [*before, f'{PROJECT}:{hung}']
        print('PASS readiness timeout restored the exact last ready image without rebuilding', flush=True)
        command(recovered, 'kill')
        assert controller.wait(timeout=max(0.1, deadline - time.monotonic())) == 0
        print('PASS fixed revision deployed and intentional shutdown exited cleanly', flush=True)
    finally:
        if controller.poll() is None:
            controller.terminate()
            try:
                controller.wait(timeout=8)
            except subprocess.TimeoutExpired:
                os.killpg(controller.pid, signal.SIGKILL)
                controller.wait(timeout=2)
        # Only the previously empty staging project and this run's exact tags.
        deadline = time.monotonic() + 20
        ids = run(*DOCKER, 'ps', '-aq', '--filter', LABEL).splitlines()
        if ids:
            run(*DOCKER, 'rm', '-f', *ids)
        networks = run(*DOCKER, 'network', 'ls', '-q', '--filter', LABEL).splitlines()
        if networks:
            run(*DOCKER, 'network', 'rm', *networks)
        built = set(run(*DOCKER, 'image', 'ls', PROJECT, '--format', '{{.Repository}}:{{.Tag}}').splitlines())
        if built.intersection(tags):
            run(*DOCKER, 'image', 'rm', '--no-prune', *sorted(built.intersection(tags)))


if __name__ == '__main__':
    image = os.environ.get('TLE_REHEARSAL_BASE', '')
    if not re.fullmatch(r'tle-gf-pilot:[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}', image):
        raise SystemExit('Set TLE_REHEARSAL_BASE to an existing local tle-gf-pilot:<tag>')
    if os.getuid() != 1000 or not __debug__:
        raise SystemExit('Run as UID 1000 with Python assertions enabled')
    os.umask(0o077)
    with socket.socket(socket.AF_UNIX) as lock, tempfile.TemporaryDirectory(prefix=PROJECT + '-') as tmp:
        lock.bind('\0' + PROJECT)
        rehearse(Path(tmp), image)
