"""Answer "is this commit part of the running code?" for deploy-gated work.

Pushing a fix is not deploying it. Anything that promises a user "this is
fixed" must wait until its commit is in the running release. An image uses
a build-time history snapshot. Native installs use Git in the bot checkout.
"""
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

_COMMIT_URL_SHA = re.compile(r'/commit/([0-9a-fA-F]{7,40})(?:[/?#]|$)')
_GIT_TIMEOUT = 10


@lru_cache(maxsize=2)
def _parse_release(raw, expected):
    data = json.loads(raw)
    checksum = data.pop('checksum')
    if checksum != hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest():
        return None
    head, commits = data['revision'], data['commits']
    if (data['version'] != 1 or not isinstance(commits, list) or not commits
            or head != commits[0] or (expected is not None and head != expected)
            or not all(re.fullmatch('[0-9a-f]{40}', item) for item in commits)
            or len(set(commits)) != len(commits)):
        return None
    if not isinstance(data['branch'], str) or not data['branch'].strip():
        return None
    history = data['history'].split('\n')
    if len(history) != min(5, len(commits)):
        return None
    for line, commit in zip(history, commits):
        short = line.partition(' ')[0]
        if not (7 <= len(short) <= 40 and commit.startswith(short)):
            return None
    for commit, length in data['minimum'].items():
        if commit not in commits or type(length) is not int or not 8 <= length <= 40:
            return None
    return data


def release_metadata():
    """Return validated image metadata. Never use the host checkout as a fallback."""
    try:
        raw = Path(os.environ['TLE_RELEASE_FILE']).read_bytes()
        return _parse_release(raw, os.getenv('TLE_RUNNING_REVISION'))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError):
        return None


def commit_sha(commit_url):
    """Extract the SHA from a GitHub commit URL, or None."""
    match = _COMMIT_URL_SHA.search(commit_url or '')
    return match.group(1).lower() if match else None


def _minimal_env():
    # Same minimal environment ;meta git uses, so both agree on which
    # repository "the running code" means.
    env = {}
    for key in ('SYSTEMROOT', 'PATH'):
        value = os.environ.get(key)
        if value is not None:
            env[key] = value
    env['LANGUAGE'] = 'C'
    env['LANG'] = 'C'
    env['LC_ALL'] = 'C'
    return env


def current_head(cwd=None):
    """The full SHA of HEAD in the bot's checkout, or None if unknowable.

    Captured once at process start it names the code actually running: a
    later ``git pull`` moves HEAD but not the loaded modules, so deploy
    checks compare against this, never against live HEAD.
    """
    if 'TLE_RELEASE_FILE' in os.environ:
        data = release_metadata()
        return data['revision'] if data else None
    try:
        result = subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=cwd, env=_minimal_env(),
            capture_output=True, text=True, timeout=_GIT_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired):
        return None
    sha = result.stdout.strip().lower()
    if result.returncode != 0 or not re.fullmatch(r'[0-9a-f]{40}', sha):
        return None
    return sha


def commit_is_deployed(sha, head, cwd=None):
    """True when ``sha`` is an ancestor of ``head`` in the bot's checkout.

    Anything that is not a clean "yes" — unknown SHA, no git, no repository,
    a timeout — is "no": the caller is deciding whether to tell someone their
    problem is fixed, and guessing wrong in that direction is the bad one.
    """
    if not sha or not head:
        return False
    if 'TLE_RELEASE_FILE' in os.environ:
        data = release_metadata()
        if not data or data['revision'] != head or not re.fullmatch('[0-9a-fA-F]{7,40}', sha):
            return False
        prefix = sha.lower()
        matches = [item for item in data['commits'] if item.startswith(prefix)]
        return len(matches) == 1 and len(prefix) >= data['minimum'].get(matches[0], 7)
    try:
        result = subprocess.run(
            ['git', 'merge-base', '--is-ancestor', sha, head],
            cwd=cwd, env=_minimal_env(), stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, timeout=_GIT_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0
