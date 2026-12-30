"""Moderator clock changes through real prefix/slash parsing, the judge and SQLite."""
import asyncio
from unittest.mock import AsyncMock

import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import THIRD, text
from blitz_tests.test_blitz import game, submit
from blitz_tests.test_blitz_controls import duel
from blitz_tests.test_blitz_debug import staff
from blitz_tests.test_blitz_mod import command_channel
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import clock_controls, display, duel_controls, judge, reroll, timing
from tle.blitz.feed import clock
from tle.blitz.model import BlitzError, Match


@pytest.mark.parametrize('value,seconds', [
    ('3', 180), ('5m', 300), ('90S', 90), ('00:01', 1), ('12:30', 750), ('120:59', 7259)])
def test_units(value, seconds):
    assert clock_controls.parse_time(value) == seconds


@pytest.mark.asyncio
@pytest.mark.parametrize('action,value', [('clock', ''), ('add_time', '5m'), ('rewind', '0:00')])
async def test_staff_only_and_thread_only(monkeypatch, tmp_path, action, value):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        options = dict(action=action, time=value)
        for route in ('duel', 'challenge', 'mod'):
            with pytest.raises(commands.CommandInvokeError, match='Moderator'):
                await harness.invoke(bot, here, f';blitz {route} {action} {value}'.strip())
        denied = await slash(bot, here, 'mod', expect_error=True, **options)
        assert 'Moderator' in denied['embed'].description
        staff(monkeypatch)
        for wrong in (channel, command_channel(77), command_channel(thread.id, 77)):
            with pytest.raises(commands.CommandInvokeError, match='duel thread'):
                await harness.invoke(bot, wrong, f';blitz duel {action} {value}'.strip())
        assert 'duel thread' in (await slash(bot, channel, 'mod', expect_error=True, **options))['embed'].description
        assert cog.store.get(m.id) == m and not cog.store.pending_feed()


@pytest.mark.asyncio
async def test_extend_rewind_and_read_clock_after_restart(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch, 'Admin')
        monkeypatch.setattr('time.time', lambda: 1915.9)
        await harness.invoke(bot, here, ';blitz duel clock')
        assert here.sent[-1][0] == '`15:00` elapsed · `25:00` left'
        assert cog.store.get(m.id) == m
        await harness.invoke(bot, here, ';blitz duel ADD_TIME 5m', user_id=THIRD)
        added = cog.store.get(m.id)
        assert added.ends_at == m.ends_at + 300
        assert added.starts_at == m.starts_at and added.tiles == m.tiles
        assert clock(added, 1915) == '`15:00`'
        assert f'Ends <t:{added.ends_at}:R>' in text(board.view)
        assert added.context['clock_edits'][0]['actor'] == THIRD
        assert '45 min' in display.rules(added).description
        await slash(bot, here, 'mod', action='rewind', time='12:30')
        saved = cog.store.get(m.id)
        assert saved.ends_at == m.ends_at + 450
        assert clock(saved, 1915) == '`12:30`' and clock(saved, 1914) == '`14:59`'
        assert saved.starts_at == m.starts_at and saved.tiles == m.tiles
        assert f'Ends <t:{saved.ends_at}:R>' in text(board.view)
        assert saved.events == m.events and 'pauses' not in saved.context
        thread.send = AsyncMock()
        await cog.publish_feed()
        assert thread.send.await_count == 2
        assert 'Added `05:00`' in thread.send.await_args_list[0].args[0]
        assert 'Rewound `15:00` → `12:30`' in thread.send.await_args.args[0]
        assert not thread.send.await_args.kwargs['allowed_mentions'].to_dict()['parse']
        await harness.invoke(bot, here, ';blitz mod help')
        card = here.sent[-1][1]['embed']
        for phrase in (';blitz duel add_time 5m', ';blitz duel rewind 12:30', ';blitz duel clock'):
            assert phrase in card.description
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        staff(monkeypatch)
        monkeypatch.setattr('time.time', lambda: 1945)
        await slash(bot, here, 'mod', action='clock')
        assert here.sent[-1][0] == '`13:00` elapsed · `32:00` left'
        assert cog.store.get(m.id) == saved
        # A submission beyond the original deadline is valid after an extension.
        cog.api.history.return_value = [submit(saved, 'Alice', m.ends_at + 5, 1)]
        monkeypatch.setattr('time.time', lambda: m.ends_at + 10)
        await cog.service.tick()
        assert cog.store.get(m.id).events[0]['time'] == m.ends_at + 5


@pytest.mark.asyncio
async def test_bad_times_and_inactive_duels_are_unchanged(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        monkeypatch.setattr('time.time', lambda: 1100)
        for args in ('add_time', 'add_time 0', 'add_time -3', 'add_time 241m', 'add_time 1:60',
                     'add_time 3x', 'add_time 1.5', 'rewind 02:00', 'rewind 1:25', 'rewind 0:4',
                     'rewind', 'rewind 4s Bob', 'add_time 5m 1m', 'rewind ' + '9' * 500):
            with pytest.raises(commands.CommandInvokeError):
                await harness.invoke(bot, here, ';blitz duel ' + args)
        for args in (dict(action='add_time', problem='A'), dict(action='rewind', time='5s', player='blue'),
                     dict(action='award', problem='A', player='red', time='1m'), dict(action='clock', time='5m')):
            await slash(bot, here, 'mod', expect_error=True, **args)
        monkeypatch.setattr('time.time', lambda: m.ends_at)
        with pytest.raises(commands.CommandInvokeError, match='not active'):
            await harness.invoke(bot, here, ';blitz duel add_time 5m')
        assert cog.store.get(m.id) == m and not cog.store.pending_feed()
        for state in ('scheduled', 'finished', 'settling', 'cancelled'):
            m.state = state
            cog.store.save(m)
            with pytest.raises(commands.CommandInvokeError, match='not active'):
                await harness.invoke(bot, here, ';blitz duel rewind 0')
            assert cog.store.get(m.id) == m


@pytest.mark.asyncio
async def test_pause_break_and_overlapping_commands(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        judge.apply(m, [submit(m, 'Alice', 1100, 10)], 1120, 0, 1120)
        cog.store.save(m)
        monkeypatch.setattr('time.time', lambda: 1130)
        await harness.invoke(bot, here, ';blitz duel pause')
        monkeypatch.setattr('time.time', lambda: 5000)
        await harness.invoke(bot, here, ';blitz mod rewind 00:50')
        await asyncio.gather(harness.invoke(bot, here, ';blitz duel add_time 10s'),
                             slash(bot, here, 'mod', action='add_time', time='20s'))
        saved = cog.store.get(m.id)
        assert saved.next_at == 1180 and saved.ends_at == m.ends_at + 75
        assert saved.tiles == m.tiles and saved.events == m.events
        assert clock(saved, 1100) == '`01:25`' and clock(saved, 5000) == '`00:50`'
        assert '39:40 left' in text(board.view)
        assert '40 min 30s' in display.rules(saved).description
        assert timing.paused(saved)
        await harness.invoke(bot, here, ';blitz duel resume')
        resumed = cog.store.get(m.id)
        assert resumed.next_at == 5050 and resumed.ends_at == 5000 + 2380
        assert judge.open_after_break(resumed, 5057)
        assert clock(resumed, 5057) == '`01:40`'
        assert resumed.ends_at == 5057 + 2330


@pytest.mark.parametrize('target,charged', [('00:45', 45), ('01:20', 60)])
def test_rewind_during_judging_keeps_actual_ac_and_no_double_credit(target, charged):
    m = game()
    m.context['kind'] = 'challenge'
    pending = submit(m, 'Bob', 1060, 1, 'TESTING')
    judge.apply(m, [pending], 1070, 0, 1070)
    clock_controls.control(m, 'rewind', target, 1, 1090)
    assert not timing.excluded(m, 1060)
    assert m.context['pending_at'] == 1060
    m = Match.from_dict(m.to_dict())
    pending['verdict'] = 'OK'
    judge.apply(m, [pending], 1150, 0, 1150)
    assert m.events[0]['time'] == 1060 and m.events[0]['team'] == 'red'
    assert clock(m, 1060) == '`01:00`'
    assert m.ends_at == 1150 + 2400 - charged
    assert timing.game_elapsed(m, 1150) == charged
    assert m.next_at == 1210


@pytest.mark.asyncio
async def test_rewind_and_skip_refund_charge_only_earlier_problems(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        judge.apply(m, [submit(m, 'Bob', 1020, 1)], 1030, 0, 1030)
        assert judge.open_after_break(m, 1090)
        cog.store.save(m)
        monkeypatch.setattr('time.time', lambda: 1250)
        await harness.invoke(bot, here, ';blitz duel rewind 1:40')
        await harness.invoke(bot, here, ';blitz duel add_time 1')
        saved = cog.store.get(m.id)
        assert timing.game_elapsed(saved, 1250) == 100
        duel_controls.begin_reroll(saved)
        cog.store.save(saved)
        await harness.invoke(bot, here, ';blitz duel clock')
        assert here.sent[-1][0] == 'Paused · `01:40` elapsed · `39:20` left'
        with pytest.raises(commands.CommandInvokeError, match='automatically'):
            await harness.invoke(bot, here, ';blitz duel add_time 5m')
        monkeypatch.setattr('time.time', lambda: 1260)
        assert await reroll.finish_reroll(cog.service, cog.store.get(m.id))
        new = cog.store.get(m.id)
        assert new.ends_at - 1260 == 2400 + 60 - 65
        assert clock(new, 1260) == '`01:05`'
        assert new.tiles[1].available_at == 1260
        assert new.events == m.events and new.tiles[0] == m.tiles[0]
        assert new.tiles[1].problem != m.tiles[1].problem


def test_extending_a_short_break_reopens_next_problem_and_preserves_scores():
    m = game(minutes=10)
    m.context['kind'] = 'challenge'
    judge.apply(m, [submit(m, 'Alice', 1580, 1)], 1588, 0, 1588)
    assert not judge.waiting(m)
    clock_controls.control(m, 'add_time', '45s', 2, 1590)
    assert judge.waiting(m) and m.next_at == 1648
    assert judge.open_after_break(m, 1649)
    assert m.ends_at == 1654 and len(m.tiles) == 2
    assert 'Alice' in str(display.details(m).to_dict())
    with pytest.raises(BlitzError):
        clock_controls.control(m, 'rewind', '11m', 2, 1650)
