"""Thread creation errors must distinguish denied permissions from lost replies."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import discord
import pytest

from . import command_harness
from .test_standalone_blitz import prepare


@pytest.mark.asyncio
async def test_denied_thread_creation_shows_permissions_then_reuses_starter(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await command_harness.invoke(bot, channel, ';blitz practice div3')
        run = cog.competition_runtime
        parent = run.bot.channels[channel.id]
        starter, = parent.messages
        denied = discord.Forbidden(SimpleNamespace(status=403, reason='Forbidden'),
                                   {'code': 50013, 'message': 'Missing Permissions'})
        with monkeypatch.context() as patch:
            patch.setattr(starter, 'create_thread', AsyncMock(side_effect=denied))
            await run.tick()
        assert 'Create Public Threads' in starter.content
        assert not cog.store.live()
        run.retry_at.clear()
        await run.tick()
        game, = cog.store.live()
        assert game.channel_id == starter.id
        assert parent.messages == [starter] and run.bot.thread_creates == 1


@pytest.mark.asyncio
async def test_uncertain_thread_creation_recovers_same_thread(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await command_harness.invoke(bot, channel, ';blitz practice div3')
        run = cog.competition_runtime
        starter, = run.bot.channels[channel.id].messages
        create = starter.create_thread

        async def lost_response(**kwargs):
            await create(**kwargs)
            raise discord.HTTPException(SimpleNamespace(status=502, reason='Bad Gateway'), 'lost response')

        monkeypatch.setattr(starter, 'create_thread', lost_response)
        await run.tick()
        game, = cog.store.live()
        assert game.channel_id == starter.id and run.bot.thread_creates == 1
