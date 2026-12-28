"""Print the Git metadata for one exact release, for an image without .git."""
import hashlib
import json
import os
import re
import subprocess
import sys


def git(*args):
    env = {key: os.environ[key] for key in ('PATH', 'SYSTEMROOT') if key in os.environ}
    env['LC_ALL'] = 'C'
    return subprocess.check_output(
        ['git', '--no-replace-objects', *args], env=env, timeout=30,
        encoding='utf-8', errors='replace').strip()


def metadata(revision):
    if not re.fullmatch('[0-9a-f]{40}', revision):
        raise ValueError('Expected a full commit SHA')
    if git('rev-parse', '--is-shallow-repository') != 'false':
        raise ValueError('Release metadata requires complete Git history')
    if git('rev-parse', '--verify', revision + '^{commit}') != revision:
        raise ValueError('Expected a commit, not a tag')

    # Include the merged side branches, unlike the rollback candidate list.
    # Let Git lengthen ambiguous abbreviations even when the conflicting
    # object is a tree, blob, or commit outside this release's history.
    rows = git('log', '--abbrev=7', '--format=%H %h', revision, '--').splitlines()
    commits = []
    minimum = {}
    for row in rows:
        full, short = row.split()
        commits.append(full)
        if len(short) > 7:
            minimum[full] = len(short)

    branch = 'HEAD'  # Same display as a detached fallback worktree.
    if revision == git('rev-parse', 'HEAD'):
        branch = git('rev-parse', '--abbrev-ref', 'HEAD')
    history = git('log', '--encoding=UTF-8', '--abbrev=7', '--format=%h %s',
                  '-5', revision, '--')
    data = dict(version=1, revision=revision, branch=branch, history=history,
                commits=commits, minimum=minimum)
    # Detect accidental corruption, including a syntactically valid altered SHA.
    data['checksum'] = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
    return data


if __name__ == '__main__':
    if len(sys.argv) != 2:
        raise SystemExit('Usage: release_metadata.py FULL_COMMIT_SHA')
    print(json.dumps(metadata(sys.argv[1]), separators=(',', ':')))
