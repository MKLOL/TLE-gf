"""Build and verify immutable releases without exposing the checkout to Docker."""
from dataclasses import dataclass, asdict
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
import time

import release_metadata

SHA = re.compile('[0-9a-f]{40}')
IMAGE = re.compile('sha256:[0-9a-f]{64}')
DOCKER = ['sudo', '-n', '/usr/bin/docker']
MAX_REVISIONS = 12
ENV = {k: os.environ[k] for k in ('PATH', 'HOME', 'LANG', 'SSH_AUTH_SOCK') if k in os.environ}
ENV['GIT_TERMINAL_PROMPT'] = '0'


def report(text):
    print(f'TLE deploy: {text}', file=sys.stderr, flush=True)


def run(*args, timeout=20, **kwargs):
    return subprocess.run(args, check=True, timeout=timeout, env=ENV, **kwargs)


def output(*args, **kwargs):
    return run(*args, stdout=subprocess.PIPE, text=True, **kwargs).stdout.strip()


def git(*args, **kwargs):
    return output('git', *args, **kwargs)


def write_file(path, text):
    with tempfile.NamedTemporaryFile(dir=path.parent, mode='w', delete=False) as tmp:
        tmp.write(text)
    os.replace(tmp.name, path)


def update(good):
    """Fast-forward only. Refuse to guess what to deploy after a failed pull."""
    git('diff', '--quiet', 'HEAD', '--')
    if git('ls-files', '--others', '--exclude-standard', '--', 'tle'):
        raise ValueError('Untracked code in tle/')
    git('fetch', '--no-tags', timeout=45)
    target = git('rev-parse', '@{upstream}')
    if not SHA.fullmatch(target):
        raise ValueError('Invalid upstream')
    git('merge-base', '--is-ancestor', good, target)
    git('merge-base', '--is-ancestor', 'HEAD', target)
    git('merge', '--ff-only', '--no-overwrite-ignore', target)
    if git('rev-parse', 'HEAD') != target:
        raise ValueError('Unexpected change to HEAD')
    return target


def history(target, good):
    if target == good:
        return [good]
    try:
        revisions = git('rev-list', '--first-parent', '--ancestry-path',
                        f'--max-count={MAX_REVISIONS - 1}', f'{good}..{target}').splitlines()
    except (OSError, subprocess.SubprocessError):
        revisions = []
    if not revisions or revisions[0] != target:
        return [target, good]
    return revisions + [good]


@dataclass(frozen=True)
class Release:
    revision: str
    image: str

    def __post_init__(self):
        if not SHA.fullmatch(self.revision) or not IMAGE.fullmatch(self.image):
            raise ValueError('Invalid revision or image ID')

    def save(self, path):
        write_file(path, json.dumps(asdict(self)) + '\n')

    @classmethod
    def load(cls, path):
        return cls(**json.loads(path.read_text()))


class PreparationError(Exception):
    def __init__(self, stage, revision=''):
        self.stage, self.revision = stage, revision
        super().__init__(f'{stage} failed for {revision or "upstream"}')


def context_at(path, revision):
    # Only committed files are sent. No environment, live databases or .git.
    with tempfile.TemporaryFile() as archive:
        run('git', 'archive', '--format=tar', revision, stdout=archive)
        archive.seek(0)
        with tarfile.open(fileobj=archive) as src:
            src.extractall(path, filter='data')
    (path / 'release.json').write_text(json.dumps(release_metadata.metadata(revision)))


class Images:
    def __init__(self, project):
        self.project = project

    def tag(self, revision):
        return f'{self.project}:{revision}'

    def lookup(self, revision):
        if not SHA.fullmatch(revision):
            raise ValueError('Invalid revision')
        try:
            raw = output(*DOCKER, 'image', 'inspect', self.tag(revision), '--format',
                         '{{.Id}} {{index .Config.Labels "org.opencontainers.image.revision"}}',
                         stderr=subprocess.DEVNULL)
        except subprocess.CalledProcessError:
            return None
        image_id, _, label = raw.partition(' ')
        if revision != label:
            raise ValueError('Unexpected release label')
        return Release(revision, image_id)

    def build(self, revision, timeout):
        with tempfile.TemporaryDirectory(prefix='tle-build-') as path:
            context_at(Path(path), revision)
            run(*DOCKER, 'build', '--build-arg', f'TLE_REVISION={revision}',
                '--tag', self.tag(revision), path, timeout=timeout)

    def smoke(self, release):
        # Explicitly remove a stuck smoke container even if the Docker CLI dies.
        name = f'{self.project}-smoke-{os.urandom(6).hex()}'
        try:
            run(*DOCKER, 'run', '--rm', '--name', name, '--network', 'none',
                '--read-only', '--tmpfs', '/tmp:mode=1777,size=256m',
                '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
                '--env', 'TLE_RUNNING_REVISION=' + release.revision,
                release.image, 'python', '/app/deploy/smoke.py', timeout=60)
        except BaseException:
            subprocess.run([*DOCKER, 'rm', '-f', name], timeout=6, env=ENV,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            raise

    def prepare(self, revision, *, timeout=480):
        stage = 'build'
        started = time.monotonic()
        try:
            release = self.lookup(revision)
            if release is None:
                self.build(revision, timeout)
                release = self.lookup(revision)
                if release is None:
                    raise ValueError('Build did not produce the expected image')
            stage = 'test'
            self.smoke(release)
            report(f'Prepared {revision} in {time.monotonic()-started:.1f}s')
            return release
        except Exception as exc:
            raise PreparationError(stage, revision) from exc


def prepare_update(images, good):
    try:
        target = update(good.revision)
    except Exception as exc:
        raise PreparationError('fetch') from exc
    return images.prepare(target)
