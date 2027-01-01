"""Reroll keeps a slot, while solo Skip advances past it."""
import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, click
from blitz_tests.test_blitz import submit
from blitz_tests.test_blitz_controls import buttons, duel
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import judge, timing
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


async def practice(cog, bot, channel):
    cog.store.track_reveals = True
    await harness.invoke(bot, channel, ';blitz practice div2')
    await cog.competition_runtime.tick()
    await cog.service.tick(on_blitz_update=cog.publish_pending)
    match, = cog.store.live()
    return match, bot.get_channel(2).get_partial_message(match.message_id)


async def test_only_owner_can_reroll_then_skip_the_replacement(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        match, board = await practice(cog, bot, channel)
        controls = buttons(board.view)
        old = judge.current(match).problem
        for name in ('Reroll', 'Skip A'):
            with pytest.raises(BlitzError):
                await controls[name].callback(click(OTHER))
        monkeypatch.setattr('time.time', lambda: 1020)
        await controls['Reroll'].callback(click(manager=False))
        assert timing.paused(cog.store.get(match.id)) and not cog.duel_votes
        assert 'Reroll' not in buttons(board.view) and 'Skip A' not in buttons(board.view)
        with pytest.raises(commands.CommandInvokeError, match='replacement'):
            await harness.invoke(bot, channel, ';blitz skip')
        monkeypatch.setattr('time.time', lambda: 1025)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        saved = cog.store.get(match.id)
        new = judge.current(saved).problem
        assert new != old and old.rating == new.rating and saved.blitz == match.blitz
        assert not saved.events and timing.game_elapsed(saved, 1025) == 0
        assert saved.ends_at == match.ends_at + 25 and not timing.paused(saved)
        for name in ('Reroll', 'Skip A'):
            with pytest.raises(BlitzError, match='no longer open'):
                await controls[name].callback(click())
        monkeypatch.setattr('time.time', lambda: 1029)
        await buttons(board.view)['Skip A'].callback(click())
        after = cog.store.get(match.id)
        assert [e['action'] for e in after.events] == ['skip']
        assert judge.scores(after) == {'blue': 0} and after.ends_at == match.ends_at + 29
        assert 'Skip B' in buttons(board.view) and 'Reroll' in buttons(board.view)


@pytest.mark.parametrize('command', ['prefix', 'slash'])
async def test_duel_reroll_command_requires_opponent_consent(monkeypatch, tmp_path, command):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        match, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        if command == 'prefix':
            await harness.invoke(bot, channel, ';blitz reroll')
        else:
            response = await slash(bot, channel, 'reroll')
            assert response['ephemeral']
        prompt, = thread.messages
        assert 'reroll **A**' in prompt.content and 'Skip' not in prompt.content
        assert prompt.allowed_mentions.to_dict() == {'users': [OTHER], 'parse': []}
        assert not timing.paused(cog.store.get(match.id))
        assert 'Skip' not in buttons(board.view)
        await prompt.view.on_timeout()
        assert prompt.content == 'Reroll request expired.'


@pytest.mark.parametrize('command', ['prefix', 'slash'])
async def test_solo_reroll_preserves_pending_ac(monkeypatch, tmp_path, command):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        match, _ = await practice(cog, bot, channel)
        pending = submit(match, 'Alice', 1003, 1, 'TESTING')
        cog.api.history.return_value = [pending]
        monkeypatch.setattr('time.time', lambda: 1010)
        await cog.service.tick()
        cog.api.history.return_value = []
        if command == 'prefix':
            await harness.invoke(bot, channel, ';blitz reroll')
        else:
            response = await slash(bot, channel, 'reroll')
            assert response['ephemeral']
        monkeypatch.setattr('time.time', lambda: 1015)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        saved = cog.store.get(match.id)
        assert not timing.paused(saved) and saved.ends_at == match.ends_at + 5
        assert judge.current(saved).problem == judge.current(match).problem
        assert saved.context['queued_attempts']
        pending['verdict'] = 'OK'
        cog.api.history.return_value = [pending]
        monkeypatch.setattr('time.time', lambda: 1021)
        await cog.service.tick()
        assert cog.store.get(match.id).events[0]['submission_id'] == 1
