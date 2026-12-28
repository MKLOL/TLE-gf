"""Exercise post-initialization notices with a local KVS and fake Discord."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import discord
import pytest

from tests.test_kvs import FakeKvsDb
from tle import constants
from tle.util import restart_notice

TIP, PARENT, GOOD = 'a' * 40, 'b' * 40, 'c' * 40


class Mentions(SimpleNamespace):
    @classmethod
    def none(cls):
        return cls(everyone=False, users=False, roles=False, replied_user=False)


@pytest.fixture
def restart(monkeypatch):
    monkeypatch.delenv('TLE_FAILED_REVISIONS', raising=False)
    monkeypatch.setenv('TLE_RUNNING_REVISION', GOOD)
    monkeypatch.setattr(discord, 'AllowedMentions', Mentions, raising=False)
    monkeypatch.setattr(constants, 'TLE_ADMIN', 'Staff')
    admin = SimpleNamespace(name='Staff', id=71, mention='<@&71>')
    guild = SimpleNamespace(id=700, roles=[SimpleNamespace(name='Admin', id=72), admin])
    message = SimpleNamespace(content='Restarting...', edit=AsyncMock())
    channel = SimpleNamespace(guild=guild, fetch_message=AsyncMock(return_value=message), send=AsyncMock())
    bot = SimpleNamespace(get_channel=Mock(return_value=channel), fetch_channel=AsyncMock(return_value=channel))
    db = FakeKvsDb()
    db.kvs_set('restart_message', '11:22')
    try:
        yield SimpleNamespace(bot=bot, channel=channel, message=message, admin=admin, db=db)
    finally:
        db.conn.close()


def finish(restart, **kwargs):
    asyncio.run(restart_notice.finish_restart(restart.bot, restart.db, **kwargs))


def test_normal_restart_edits_only_original(restart):
    finish(restart)
    restart.bot.get_channel.assert_called_once_with(11)
    restart.channel.fetch_message.assert_awaited_once_with(22)
    edit = restart.message.edit.await_args.kwargs
    assert 'Restarting...' in edit['content'] and 'Restart complete.' in edit['content']
    assert edit['allowed_mentions'] == Mentions.none()
    restart.channel.send.assert_not_awaited()
    assert restart.db.kvs_get('restart_message') is None


def test_rollback_pings_only_configured_role_in_original_thread_once(restart, monkeypatch):
    monkeypatch.setenv('TLE_FAILED_REVISIONS', f'{TIP},{PARENT}')
    restart.bot.get_channel.return_value = None
    finish(restart)
    finish(restart)
    restart.bot.fetch_channel.assert_awaited_once_with(11)
    restart.channel.send.assert_awaited_once()
    alert = restart.channel.send.await_args.kwargs
    assert alert['allowed_mentions'] == Mentions(
        everyone=False, users=False, roles=[restart.admin], replied_user=False)
    assert alert['content'].startswith('<@&71> ')
    links = [f'https://github.com/MKLOL/TLE-gf/commit/{sha}' for sha in (TIP, PARENT, GOOD)]
    order = [alert['content'].index(link) for link in links]
    assert order == sorted(order)
    assert 'Recovered' in restart.message.edit.await_args.kwargs['content']


def test_degraded_restart_alerts_even_if_message_is_deleted(restart):
    restart.channel.fetch_message.side_effect = discord.NotFound()
    finish(restart, degraded=True)
    restart.channel.send.assert_awaited_once()
    content = restart.channel.send.await_args.kwargs['content']
    assert 'Blitz' in content and 'discord.py' in content and GOOD in content
    assert 'failed restart' not in content
    assert restart.db.kvs_get('restart_message') is None


def test_no_request_no_ping(restart, monkeypatch):
    restart.db.kvs_delete('restart_message')
    monkeypatch.setenv('TLE_FAILED_REVISIONS', TIP)
    finish(restart, degraded=True)
    restart.bot.get_channel.assert_not_called()
    restart.bot.fetch_channel.assert_not_awaited()
    restart.channel.send.assert_not_awaited()


def test_missing_admin_and_invalid_revisions_cannot_ping_anyone(restart, monkeypatch):
    restart.channel.guild.roles = []
    monkeypatch.setenv('TLE_FAILED_REVISIONS', f'{TIP},@everyone,<@&71>')
    monkeypatch.setenv('TLE_RUNNING_REVISION', '@here')
    finish(restart)
    alert = restart.channel.send.await_args.kwargs
    assert TIP in alert['content'] and '@' not in alert['content']
    assert alert['allowed_mentions'] == Mentions.none()


def test_failed_send_still_edits_status_and_keeps_new_request(restart, monkeypatch):
    monkeypatch.setenv('TLE_FAILED_REVISIONS', TIP)

    async def denied(**kwargs):
        restart.db.kvs_set('restart_message', '33:44')
        raise discord.Forbidden()

    restart.channel.send.side_effect = denied
    finish(restart)
    restart.channel.send.assert_awaited_once()
    assert 'Recovered' in restart.message.edit.await_args.kwargs['content']
    assert restart.db.kvs_get('restart_message') == '33:44'


def test_timeout_retries_with_same_nonce(restart, monkeypatch):
    monkeypatch.setenv('TLE_FAILED_REVISIONS', TIP)
    monkeypatch.setattr(asyncio, 'sleep', AsyncMock())
    restart.channel.send.side_effect = [asyncio.TimeoutError(), None]
    finish(restart)
    requests = restart.channel.send.await_args_list
    assert len(requests) == 2
    assert requests[0].kwargs['nonce'] == requests[1].kwargs['nonce'] == 'rst-22'


def test_transient_channel_failure_retries_original_thread_once(restart, monkeypatch):
    monkeypatch.setenv('TLE_FAILED_REVISIONS', TIP)
    monkeypatch.setattr(asyncio, 'sleep', AsyncMock())
    restart.bot.get_channel.return_value = None
    restart.bot.fetch_channel.side_effect = [asyncio.TimeoutError(), restart.channel]
    finish(restart)
    assert [c.args for c in restart.bot.fetch_channel.await_args_list] == [(11,), (11,)]
    restart.channel.send.assert_awaited_once()
    restart.message.edit.assert_awaited_once()


def test_persistent_channel_error_stops_after_two_attempts(restart, monkeypatch):
    monkeypatch.setenv('TLE_FAILED_REVISIONS', TIP)
    monkeypatch.setattr(asyncio, 'sleep', AsyncMock())
    restart.bot.get_channel.return_value = None
    restart.bot.fetch_channel.side_effect = OSError()
    finish(restart)
    assert restart.bot.fetch_channel.await_count == 2
    restart.channel.send.assert_not_awaited()


def test_inaccessible_channel_never_redirects_alert(restart, monkeypatch):
    monkeypatch.setenv('TLE_FAILED_REVISIONS', TIP)
    restart.bot.get_channel.return_value = None
    restart.bot.fetch_channel.side_effect = discord.Forbidden()
    finish(restart)
    restart.bot.fetch_channel.assert_awaited_once_with(11)
    restart.channel.send.assert_not_awaited()
    assert restart.db.kvs_get('restart_message') is None


def test_many_failures_fit_discord_limit(restart, monkeypatch):
    monkeypatch.setenv('TLE_FAILED_REVISIONS', ','.join(f'{i:040x}' for i in range(100)))
    finish(restart, degraded=True)
    content = restart.channel.send.await_args.kwargs['content']
    assert GOOD in content and '88 more' in content and len(content) <= 2000
    assert f'{0:040x}' in content and f'{99:040x}' in content
