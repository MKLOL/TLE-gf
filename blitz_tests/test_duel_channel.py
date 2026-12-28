"""Exercise Blitz against the same SQLite setting used by ;duel set_channel."""
from contextlib import closing
from unittest.mock import Mock

import discord
import pytest
from discord.ext import commands

from tle.blitz import duels
from tle.blitz.model import BlitzError
from tle.util.db.user_db_conn import UserDbConn

from . import command_harness as harness
from .competition_harness import Channel
from .helpers import OTHER, click
from .test_blitz_controls import duel
from .test_standalone_blitz import prepare, send_review, slash

pytestmark = pytest.mark.asyncio


@pytest.fixture
def settings(tmp_path):
    with closing(UserDbConn(str(tmp_path / 'user.db'))) as db:
        yield db


async def test_unset_and_wrong_channel_on_both_command_routes(monkeypatch, tmp_path, settings):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    monkeypatch.setattr(duels, 'server_database', lambda: settings)
    async with bot:
        for error in (';duel set_channel', '<#33>'):
            for cmd in ('duel bob', 'duel bob +unrated', 'duel bob +div3', 'duel +custom',
                        'practice', 'solo +custom', 'accept'):
                with pytest.raises(commands.CommandInvokeError, match=error):
                    await harness.invoke(bot, channel, ';blitz ' + cmd)
            for name, args in [('duel', dict(opponent=people[OTHER])), ('custom', {}),
                               ('practice', dict(custom=True)), ('accept', {})]:
                data = await slash(bot, channel, name, expect_error=True, **args)
                assert error in data['embed'].description
            settings.set_duel_channel(1, 33)
        assert not cog.store.competitions()
        cog.api.query.assert_not_awaited()
        for cmd in ('help', 'rules', 'stats', 'leaderboard', 'rating'):
            await harness.invoke(bot, channel, ';blitz ' + cmd)
        settings.set_duel_channel(1, channel.id)
        thread = Mock(spec=discord.Thread, id=987, parent_id=channel.id)
        with pytest.raises(commands.CommandInvokeError, match='<#2>'):
            await harness.invoke(bot, thread, ';blitz duel bob')
        await slash(bot, channel, 'practice', division='D2')
        await cog.competition_runtime.tick()
        game, = cog.store.live()
        assert game.context['board_channel'] == channel.id
        assert game.channel_id != channel.id


async def test_channel_move_closes_old_challenge_and_allows_new_one(monkeypatch, tmp_path, settings):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    monkeypatch.setattr(duels, 'server_database', lambda: settings)
    settings.set_duel_channel(1, channel.id)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        await send_review(channel, people)
        run = cog.competition_runtime
        old, = run.bot.channels[2].messages
        settings.set_duel_channel(1, 33)
        with pytest.raises(BlitzError, match='<#33>'):
            await old.view.act(click(OTHER), 'accept')
        with pytest.raises(commands.CommandInvokeError, match='<#33>'):
            await harness.invoke(bot, channel, ';blitz accept', user_id=OTHER)
        assert not cog.store.live()
        # A pending invite at the old address must not block the new one, even before the next tick.
        channel.id = 33
        parent = run.bot.channels[33] = Channel(run.bot, 33)
        await harness.invoke(bot, channel, ';blitz duel bob')
        await send_review(channel, people)
        await harness.invoke(bot, channel, ';blitz accept', user_id=OTHER)
        invitation, = parent.messages
        request = click(OTHER)
        request.channel_id = 33
        await invitation.view.act(request, 'accept')
        await run.tick()
        game, = cog.store.live()
        assert game.context['board_channel'] == 33 and game.channel_id == parent.messages[-1].id
        assert 'Challenge closed' in old.content and not old.view.children
        assert run.bot.thread_creates == 1


async def test_recheck_channel_after_cf_lookup(monkeypatch, tmp_path, settings):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    monkeypatch.setattr(duels, 'server_database', lambda: settings)
    settings.set_duel_channel(1, channel.id)

    async def move_channel(*args, **kwargs):
        settings.set_duel_channel(1, 33)
        return [dict(handle='Alice', rating=2100)]

    async with bot:
        cog.api.query.side_effect = move_channel
        with pytest.raises(commands.CommandInvokeError, match='<#33>'):
            await harness.invoke(bot, channel, ';blitz practice')
        assert not cog.store.competitions()


async def test_move_preserves_existing_game_controls(monkeypatch, tmp_path, settings):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    monkeypatch.setattr(duels, 'server_database', lambda: settings)
    settings.set_duel_channel(1, channel.id)
    async with bot:
        game, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        settings.set_duel_channel(1, 33)
        await cog.competition_runtime.tick()
        assert cog.store.get(game.id).state == 'active'
        channel.id = thread.id
        await harness.invoke(bot, channel, ';blitz board')
        assert channel.sent[-1][1]['view'].match_id == game.id
        await harness.invoke(bot, channel, ';blitz resign')
        assert channel.sent[-1][1]['view'].match_id == game.id


async def test_retried_invite_cannot_reappear_in_previous_channel(monkeypatch, tmp_path, settings):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    monkeypatch.setattr(duels, 'server_database', lambda: settings)
    settings.set_duel_channel(1, channel.id)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        run = cog.competition_runtime
        parent = run.bot.channels[2]
        with monkeypatch.context() as patch:
            patch.setattr(parent, 'send', Mock(side_effect=TimeoutError()))
            with pytest.raises(TimeoutError):
                await send_review(channel, people)
        settings.set_duel_channel(1, 33)
        await run.tick()
        with pytest.raises(BlitzError, match='<#33>'):
            await send_review(channel, people)
        assert not parent.messages and not cog.store.pending_competitions()
        assert not cog.store.live()
