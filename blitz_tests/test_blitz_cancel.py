"""Moderator cancellation of existing duels, including stale confirmations."""
import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD, click, text
from blitz_tests.test_blitz_controls import duel
from blitz_tests.test_blitz_debug import staff
from blitz_tests.test_blitz_mod import command_channel
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


def press(thread, uid=THIRD, manager=True):
    req = click(uid, manager=manager)
    req.channel_id = thread.id
    return req


@pytest.mark.parametrize('state', ['active', 'paused', 'break', 'settling', 'reroll', 'scheduled'])
async def test_cancel_existing_duel(monkeypatch, tmp_path, state):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        if state in ('paused', 'reroll'):
            m.context['paused_at'] = 1015
            if state == 'reroll':
                m.context['reroll'] = m.tiles[0].problem.key
        elif state == 'break':
            m.next_at = 1050
        elif state != 'active':
            m.state = state
        cog.store.save(m)
        await harness.invoke(bot, here, ';blitz duel cancel', user_id=THIRD)
        view = here.sent[-1][1]['view']
        assert cog.store.get(m.id) == m
        for req in (press(thread, OTHER), press(thread, manager=False), click(THIRD)):
            with pytest.raises(BlitzError):
                await view.confirm.callback(req)
        await view.confirm.callback(press(thread))
        saved = cog.store.get(m.id)
        assert saved.state == 'cancelled' and saved.context['cancelled_by'] == THIRD
        assert not saved.winner and not saved.context['result']['rated']
        assert 'Match cancelled' in text(board.view)
        await cog.restore_boards()
        await cog.competition_runtime.tick()
        await cog.service.tick()
        await cog.publish_feed()
        assert not cog.store.live() and not cog.store.unsettled_games()
        assert len(thread.messages) == 1 and 'cancelled' in thread.messages[0].content
        for uid in (3, OTHER):
            assert not cog.store.rating(1, uid)['games']
            cog.competitions.require_available(1, [uid])
        with pytest.raises(BlitzError):
            await view.confirm.callback(press(thread))
        with pytest.raises(commands.CommandInvokeError, match='already ended'):
            await harness.invoke(bot, here, ';blitz mod cancel')


async def test_dismiss_or_late_confirmation_cannot_change_result(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch, 'Admin')
        view = (await slash(bot, here, 'mod', action='cancel'))['view']
        await view.keep.callback(press(thread, 3))
        assert cog.store.get(m.id) == m
        view = (await slash(bot, here, 'mod', action='cancel'))['view']
        cog.competitions.resign(m, OTHER)
        with pytest.raises(BlitzError, match='already ended'):
            await view.confirm.callback(press(thread, 3))
        assert cog.store.get(m.id).winner == 'blue'
        assert cog.store.rating(1, 3)['wins'] == 1
