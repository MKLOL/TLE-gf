"""Exercise the two-phase Discord restart using an offline fake host."""
import asyncio
import datetime
import json
import os
import re
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import discord
import pytest

from tests.test_kvs import FakeKvsDb
from tle import constants
from tle.cogs.meta import Meta
from tle.util import codeforces_common as cf_common
from tle.util import restart_handoff, restart_notice

REVISION = '8' * 40


class Mentions(SimpleNamespace):
    @classmethod
    def none(cls):
        return cls(everyone=False, users=False, roles=False, replied_user=False)


@pytest.fixture
def restart(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    monkeypatch.setenv('TLE_CONTROL_DIR', str(tmp_path))
    monkeypatch.setattr(discord, 'AllowedMentions', Mentions, raising=False)
    monkeypatch.setattr(constants, 'TLE_ADMIN', 'Staff')
    monkeypatch.setattr(restart_handoff, '_POLL_INTERVAL', 0.001)
    monkeypatch.setattr(restart_handoff, '_TIMEOUT', 1)
    admin = SimpleNamespace(name='Staff', id=71, mention='<@&71>')
    guild = SimpleNamespace(id=700, roles=[SimpleNamespace(name='Admin', id=72), admin])
    channel = SimpleNamespace(id=9, guild=guild, send=AsyncMock())
    message = SimpleNamespace(id=123, edit=AsyncMock())
    ctx = SimpleNamespace(channel=channel, send=AsyncMock(return_value=message))
    db = FakeKvsDb()
    monkeypatch.setattr(cf_common, 'user_db', db)
    exit_bot = Mock()
    monkeypatch.setattr(os, '_exit', exit_bot)
    try:
        yield SimpleNamespace(meta=Meta(SimpleNamespace(starting=False)), db=db, ctx=ctx,
                              message=message, channel=channel, admin=admin, exit_bot=exit_bot,
                              request=tmp_path / 'request.json', response=tmp_path / 'response.json')
    finally:
        db.conn.close()


async def submit(r):
    previous = r.request.read_bytes() if r.request.exists() else None
    task = asyncio.create_task(r.meta._stop_bot(r.ctx, restart=True))
    for _ in range(100):
        await asyncio.sleep(0.001)
        if r.request.exists() and r.request.read_bytes() != previous:
            break
    request = json.loads(r.request.read_bytes())
    assert list(request) == ['id'] and re.fullmatch('[0-9a-f]{32}', request['id'])
    assert r.request.stat().st_mode & 0o077 == 0
    r.message.content = r.ctx.send.await_args.args[0]
    assert not task.done()
    assert r.db.kvs_get('restart_message') is None
    r.exit_bot.assert_not_called()
    return task, request['id']


def reply(r, request_id, status='ready', stage='test', revision=REVISION):
    response = dict(id=request_id, status=status, stage=stage, revision=revision)
    tmp = r.response.with_suffix('.tmp')
    tmp.write_text(json.dumps(response))
    tmp.replace(r.response)


def test_stays_online_until_matching_ready_and_reserves_single_restart(restart):
    r = restart

    async def scenario():
        reply(r, 'a' * 32)
        task, request_id = await submit(r)
        await r.meta._stop_bot(r.ctx, restart=True)
        await r.meta._stop_bot(r.ctx, restart=False)
        assert 'already in progress' in r.ctx.send.await_args.args[0]
        assert json.loads(r.request.read_bytes())['id'] == request_id
        r.exit_bot.assert_not_called()
        reply(r, request_id)
        await task

    asyncio.run(scenario())
    r.exit_bot.assert_called_once_with(42)
    assert r.db.kvs_get('restart_message') == '9:123'
    r.channel.send.assert_not_awaited()


def test_timestamped_handoff_is_visible_before_exit_and_kept_after_startup(restart, monkeypatch):
    r = restart
    clock = Mock()
    monkeypatch.setattr(restart_notice, 'datetime', SimpleNamespace(datetime=clock))
    r.channel.fetch_message = AsyncMock(return_value=r.message)
    bot = SimpleNamespace(get_channel=Mock(return_value=r.channel))

    async def scenario():
        editing, release = asyncio.Event(), asyncio.Event()

        async def edit(*, content, allowed_mentions):
            assert allowed_mentions == Mentions.none()
            editing.set()
            await release.wait()
            r.message.content = content

        r.message.edit.side_effect = edit
        task, request_id = await submit(r)
        initial = r.message.content
        assert re.match(r'^`\d\d:\d\d:\d\d`: Preparing update', initial)
        r.message.edit.assert_not_awaited()
        clock.now.return_value = datetime.datetime(2026, 12, 28, 19, 5, 7)
        reply(r, request_id)
        await asyncio.wait_for(editing.wait(), timeout=1)
        r.exit_bot.assert_not_called()
        release.set()
        await task
        r.exit_bot.assert_called_once_with(42)
        assert r.message.content == initial + '\n`19:05:07`: Restarting now...'
        clock.now.return_value = datetime.datetime(2026, 12, 28, 19, 5, 33)
        await restart_notice.finish_restart(bot, r.db)
        assert r.message.content == initial + '\n`19:05:07`: Restarting now...\n`19:05:33`: Restart complete.'

    asyncio.run(scenario())
    r.ctx.send.assert_awaited_once()
    r.channel.fetch_message.assert_awaited_once_with(123)
    r.channel.send.assert_not_awaited()


def test_failed_status_edit_does_not_block_ready_restart(restart):
    r = restart
    r.message.edit.side_effect = TimeoutError()

    async def scenario():
        task, request_id = await submit(r)
        reply(r, request_id)
        await task

    asyncio.run(scenario())
    r.message.edit.assert_awaited_once()
    r.exit_bot.assert_called_once_with(42)
    assert r.db.kvs_get('restart_message') == '9:123'


@pytest.mark.parametrize('stage', ['fetch', 'build', 'test', '@everyone <@&72> private stdout'])
def test_prepare_failure_alerts_only_configured_role_without_leaking_output(restart, stage):
    r = restart

    async def scenario():
        task, request_id = await submit(r)
        reply(r, request_id, 'failed', stage)
        await task

    asyncio.run(scenario())
    r.exit_bot.assert_not_called()
    assert r.db.kvs_get('restart_message') is None and not r.meta._stopping
    r.channel.send.assert_awaited_once()
    alert = r.channel.send.await_args.kwargs
    assert alert['allowed_mentions'] == Mentions(everyone=False, users=False, roles=[r.admin],
                                                replied_user=False)
    assert alert['content'].startswith('<@&71> ') and REVISION in alert['content']
    assert '@everyone' not in alert['content'] and 'private stdout' not in alert['content']
    r.message.edit.assert_awaited_once()
    edit = r.message.edit.await_args.kwargs
    assert 'Restarting now' not in edit['content']
    assert 'still running' in edit['content'] and edit['allowed_mentions'] == Mentions.none()


@pytest.mark.parametrize('status,revision', [('ready', ''), ('ready', '@everyone'), ('staged', REVISION)])
def test_ambiguous_response_cannot_stop_bot(restart, status, revision):
    r = restart

    async def scenario():
        task, request_id = await submit(r)
        reply(r, request_id, status=status, revision=revision)
        await task

    asyncio.run(scenario())
    r.exit_bot.assert_not_called()
    assert r.db.kvs_get('restart_message') is None
    assert '@everyone' not in r.channel.send.await_args.kwargs['content']


def test_timeout_releases_guard_and_late_reply_is_ignored_on_retry(restart, monkeypatch):
    r = restart

    async def scenario():
        monkeypatch.setattr(restart_handoff, '_TIMEOUT', 0.03)
        task, old = await submit(r)
        await task
        assert 'timed out' in r.message.edit.await_args.kwargs['content']
        reply(r, old)
        monkeypatch.setattr(restart_handoff, '_TIMEOUT', 1)
        task, current = await submit(r)
        assert current != old
        reply(r, current)
        await task

    asyncio.run(scenario())
    r.exit_bot.assert_called_once_with(42)
    r.channel.send.assert_awaited_once()


def test_unavailable_control_directory_does_not_fall_back_to_native_exit(restart):
    r = restart
    r.request.parent.chmod(0o755)
    r.channel.send.side_effect = discord.Forbidden()
    asyncio.run(r.meta._stop_bot(r.ctx, restart=True))
    r.exit_bot.assert_not_called()
    assert r.db.kvs_get('restart_message') is None
    assert not r.request.exists()
    assert 'still running' in r.message.edit.await_args.kwargs['content']


def test_intentional_kill_never_requests_an_update(restart):
    r = restart
    asyncio.run(r.meta._stop_bot(r.ctx, restart=False))
    r.exit_bot.assert_called_once_with(0)
    assert not r.request.exists()
    assert r.db.kvs_get('restart_message') is None
