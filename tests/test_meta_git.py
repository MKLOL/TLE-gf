import asyncio
import subprocess
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tle.cogs.meta import Meta


@pytest.mark.parametrize('branch', ['main', 'café'])
def test_meta_git_replies_with_unicode_history(tmp_path, monkeypatch, branch):
    monkeypatch.chdir(tmp_path)
    subprocess.run(['git', 'init', '-q'], check=True)
    subprocess.run(['git', 'symbolic-ref', 'HEAD', f'refs/heads/{branch}'], check=True)
    title = 'Update nifeshe’s scores ⭐'
    subprocess.run([
        'git', '-c', 'user.name=Test', '-c', 'user.email=test@example.org',
        '-c', 'commit.gpgSign=false', '-c', 'core.hooksPath=/dev/null',
        'commit', '-q', '--allow-empty', '-m', title,
    ], check=True)

    ctx = SimpleNamespace(send=AsyncMock())
    asyncio.run(Meta.git.callback(Meta(None), ctx))
    ctx.send.assert_awaited_once()
    reply = ctx.send.await_args.args[0]
    assert f'Branch:\n  {branch}\nCommits:' in reply
    assert title in reply
