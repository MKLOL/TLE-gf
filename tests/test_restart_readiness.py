"""Boot the real initialization handler without opening a Discord connection."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import discord
import pytest

from tle.cogs.meta import Meta
from tle.util import startup


class CommandSyncFailure(discord.HTTPException):
    pass


@pytest.fixture
def boot(tmp_path, monkeypatch):
    ready = tmp_path / 'ready'
    monkeypatch.setenv('TLE_READY_FILE', str(ready))
    monkeypatch.setattr(discord.app_commands, 'CommandSyncFailure', CommandSyncFailure, raising=False)
    db = Mock()
    init = AsyncMock()
    monkeypatch.setattr(startup.cf_common, 'initialize', init, raising=False)
    monkeypatch.setattr(startup.cf_common, 'user_db', db, raising=False)
    bot = SimpleNamespace(starting=True, tree=SimpleNamespace(sync=AsyncMock(return_value=[])),
                          close=AsyncMock())
    http = SimpleNamespace(start=AsyncMock())
    complaints = SimpleNamespace(start=Mock())

    async def finish(*args, **kwargs):
        assert bot.starting and ready.exists()
        init.assert_awaited_once()
        http.start.assert_awaited_once()
        complaints.start.assert_called_once()
        bot.tree.sync.assert_awaited_once()

    notice = AsyncMock(side_effect=finish)
    monkeypatch.setattr(startup, 'finish_restart', notice)
    return SimpleNamespace(bot=bot, db=db, http=http, init=init, complaints=complaints,
                           ready=ready, notice=notice)


def run(boot):
    asyncio.run(startup.initialize_bot(boot.bot, False, boot.http, boot.complaints, {'blitz'}))


@pytest.mark.parametrize('outage', [False, True])
def test_signals_only_after_initialization(boot, outage):
    if outage:
        boot.bot.tree.sync.side_effect = discord.HTTPException()
    run(boot)
    boot.notice.assert_awaited_once_with(boot.bot, boot.db, degraded=True)
    assert boot.ready.is_file() and not boot.bot.starting
    boot.bot.close.assert_not_awaited()


@pytest.mark.parametrize('stage', ['cache', 'http', 'commands'])
def test_incomplete_initialization_closes_without_claiming_restart(boot, stage):
    if stage == 'cache':
        boot.init.side_effect = RuntimeError()
    elif stage == 'http':
        boot.http.start.side_effect = RuntimeError()
    else:
        boot.bot.tree.sync.side_effect = CommandSyncFailure()
    with pytest.raises((RuntimeError, CommandSyncFailure)):
        run(boot)
    assert not boot.ready.exists() and boot.bot.starting
    boot.bot.close.assert_awaited_once()
    boot.notice.assert_not_awaited()


@pytest.mark.parametrize('restart', [False, True])
def test_control_commands_wait_for_startup(boot, monkeypatch, restart):
    exit_bot = Mock()
    monkeypatch.setattr('os._exit', exit_bot)
    meta = Meta(boot.bot)
    ctx = SimpleNamespace(channel=SimpleNamespace(id=8), send=AsyncMock(return_value=SimpleNamespace(id=9)))
    asyncio.run(meta._stop_bot(ctx, restart=restart))
    exit_bot.assert_not_called()
    boot.db.kvs_set.assert_not_called()
    run(boot)
    asyncio.run(meta._stop_bot(ctx, restart=restart))
    exit_bot.assert_called_once_with(42 if restart else 0)
    if restart:
        boot.db.kvs_set.assert_called_once_with('restart_message', '8:9')


def test_invalid_image_never_signals_readiness(boot, monkeypatch, tmp_path):
    monkeypatch.setenv('TLE_RELEASE_FILE', str(tmp_path / 'missing.json'))
    with pytest.raises(RuntimeError, match='release metadata'):
        run(boot)
    boot.init.assert_not_awaited()
    boot.bot.close.assert_awaited_once()
    assert not boot.bot.deployment_ready and not boot.ready.exists()


def test_command_sync_failure_cannot_start_notification_worker(boot):
    boot.bot.tree.sync.side_effect = CommandSyncFailure()
    with pytest.raises(CommandSyncFailure):
        run(boot)
    boot.complaints.start.assert_not_called()
    assert not boot.bot.deployment_ready


def test_http_binds_before_ready_but_does_not_imply_readiness(boot):
    async def on_sync():
        boot.http.start.assert_awaited_once()
        assert not boot.bot.deployment_ready
        return []

    boot.bot.tree.sync.side_effect = on_sync
    run(boot)
    assert boot.bot.deployment_ready
