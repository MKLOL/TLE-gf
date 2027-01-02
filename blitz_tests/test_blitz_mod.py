"""Moderator commands must act only on the duel anchored to that thread."""
import asyncio
import time

import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import THIRD, click, text
from blitz_tests.test_blitz import submit
from blitz_tests.test_blitz_controls import buttons, duel
from blitz_tests.test_blitz_debug import staff
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import timing, transitions

pytestmark = pytest.mark.asyncio


def command_channel(thread_id, parent_id=2):
    channel = harness.Channel()
    channel.id, channel.parent_id = thread_id, parent_id
    return channel


@pytest.mark.parametrize('action', ['pause', 'resume', 'skip_break', 'reroll', 'cancel'])
async def test_thread_and_role_checks_for_every_route(monkeypatch, tmp_path, action):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        for root in ('duel', 'challenge', 'mod'):
            with pytest.raises(commands.CommandInvokeError, match='Moderator'):
                await harness.invoke(bot, here, f';blitz {root} {action}')
        denied = await slash(bot, here, 'mod', action=action, expect_error=True)
        assert 'Moderator' in denied['embed'].description
        staff(monkeypatch)
        for elsewhere in (channel, command_channel(777), command_channel(thread.id, 777)):
            with pytest.raises(commands.CommandInvokeError, match='duel thread'):
                await harness.invoke(bot, elsewhere, f';blitz duel {action}')
        error = await slash(bot, channel, 'mod', action=action, expect_error=True)
        assert 'duel thread' in error['embed'].description
        with pytest.raises(commands.TooManyArguments):
            await harness.invoke(bot, here, f';blitz duel {action} bob')
        assert cog.store.get(m.id) == m and not cog.store.pending_feed()


async def test_only_staff_see_controls_and_practice_has_no_duel_commands(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz help')
        assert not channel.sent[-1][1]['embed'].fields
        staff(monkeypatch, 'Admin')
        await harness.invoke(bot, channel, ';blitz help')
        assert ';blitz mod help' in channel.sent[-1][1]['embed'].fields[0].value
        await harness.invoke(bot, channel, ';blitz mod help')
        card = channel.sent[-1][1]['embed']
        for action in ('skip_break', 'pause', 'resume', 'reroll', 'cancel'):
            assert f';blitz duel {action}' in card.description
        await harness.invoke(bot, channel, ';blitz practice')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        m, = cog.store.live()
        with pytest.raises(commands.CommandInvokeError, match='duel thread'):
            await harness.invoke(bot, command_channel(m.channel_id), ';blitz duel pause')
        assert cog.store.get(m.id) == m


async def test_staff_clock_closes_vote_and_rejects_closed_duel(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        await buttons(board.view)['Pause'].callback(click(manager=False))
        staff(monkeypatch, 'Admin')
        monkeypatch.setattr('time.time', lambda: 1020)
        await harness.invoke(bot, here, ';blitz duel PAUSE', user_id=THIRD)
        assert not cog.duel_votes and timing.paused(cog.store.get(m.id))
        assert 'Paused by a moderator' in text(board.view)
        for action in ('skip_break', 'reroll'):
            with pytest.raises(commands.CommandInvokeError, match='Resume'):
                await harness.invoke(bot, here, f';blitz duel {action}')
        monkeypatch.setattr('time.time', lambda: 1080)
        await slash(bot, here, 'mod', action='resume')
        saved = cog.store.get(m.id)
        assert saved.ends_at == m.ends_at + 60 and not timing.paused(saved)
        assert 'Pause' in buttons(board.view)
        cog.competitions.resign(saved, 3)
        with pytest.raises(commands.CommandInvokeError, match='not active'):
            await harness.invoke(bot, here, ';blitz duel pause')
        assert cog.store.get(m.id).state == 'finished'


async def test_skip_break_shortens_one_break_and_checks_both_histories(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        with pytest.raises(commands.CommandInvokeError, match='no break'):
            await harness.invoke(bot, here, ';blitz duel skip_break')
        monkeypatch.setattr('time.time', lambda: 1110)
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 1)]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        waiting = cog.store.get(m.id)
        assert waiting.next_at == 1170 and waiting.ends_at == m.ends_at + 90
        old = cog._transitions[m.id][1]
        seen = next(p for p in waiting.reserve if p.rating == m.blitz['ratings'][1])
        cog.api.history.reset_mock()
        cog.api.history.return_value = [submit(m, 'Alice', 1111, 2, problem=seen)]
        monkeypatch.setattr('time.time', lambda: 1120)
        await harness.invoke(bot, here, ';blitz duel skip_break', user_id=THIRD)
        await asyncio.gather(old, return_exceptions=True)
        if m.id in cog._transitions:
            await asyncio.wait_for(cog._transitions[m.id][1], 1)
        opened = cog.store.get(m.id)
        assert cog.api.history.await_count == 2 and not cog.service.checking_breaks
        assert opened.tiles[1].problem != seen and opened.tiles[1].available_at == 1120
        assert opened.tiles[1].problem.url in text(board.view)
        assert opened.ends_at == waiting.ends_at and opened.events == waiting.events
        assert opened.next_at is None and opened.blitz['pause'] == 60
        assert len([line for *_, line in cog.store.pending_feed() if '[Problem B]' in line]) == 1
        with pytest.raises(commands.CommandInvokeError, match='no break'):
            await harness.invoke(bot, here, ';blitz duel skip_break')
        monkeypatch.setattr('time.time', lambda: 1130)
        cog.api.history.return_value = [submit(opened, 'Bob', 1125, 3)]
        await cog.service.tick()
        assert cog.store.get(m.id).next_at == 1190


@pytest.mark.parametrize('already_solved', [False, True])
async def test_moderator_reroll_checks_earlier_submissions(monkeypatch, tmp_path, already_solved):
    async def wait_until(deadline):
        while time.time() < deadline:
            await asyncio.sleep(0)

    monkeypatch.setattr(transitions, 'wait_until', wait_until)
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        monkeypatch.setattr('time.time', lambda: 1030)
        await harness.invoke(bot, here, ';blitz duel reroll', user_id=THIRD)
        assert 'Finding a new problem A' in text(board.view) and not cog.duel_votes
        with pytest.raises(commands.CommandInvokeError, match='automatically'):
            await harness.invoke(bot, here, ';blitz duel resume')
        if already_solved:
            cog.api.history.return_value = [submit(m, 'Bob', 1028, 1)]
        monkeypatch.setattr('time.time', lambda: 1033)
        await asyncio.wait_for(cog._transitions[m.id][1], 1)
        saved = cog.store.get(m.id)
        assert not timing.paused(saved)
        if already_solved:
            assert saved.events[0]['time'] == 1028 and saved.next_at == 1093
            assert saved.tiles[0].problem == m.tiles[0].problem
        else:
            assert saved.tiles[0].problem.rating == m.tiles[0].problem.rating
            assert saved.tiles[0].problem != m.tiles[0].problem and not saved.events
