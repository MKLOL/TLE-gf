"""Staff scoring through the production command parser, board and SQLite outbox."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD, click, text
from blitz_tests.test_blitz import submit
from blitz_tests.test_blitz_controls import buttons, duel
from blitz_tests.test_blitz_debug import staff
from blitz_tests.test_blitz_mod import command_channel
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import display, duels, judge, rulings, tables, timing
from tle.blitz.history import history_line

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize('action', ['award A Bob', 'void A', 'restore A'])
async def test_authorization_and_invalid_targets(monkeypatch, tmp_path, action):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        for root in ('duel', 'challenge', 'mod'):
            with pytest.raises(commands.CommandInvokeError, match='Moderator'):
                await harness.invoke(bot, here, f';blitz {root} {action}')
        denied = await slash(bot, here, 'mod', action=action.split()[0], problem='A', expect_error=True)
        assert 'Moderator' in denied['embed'].description
        staff(monkeypatch)
        for wrong in (channel, command_channel(777), command_channel(thread.id, 777)):
            with pytest.raises(commands.CommandInvokeError, match='duel thread'):
                await harness.invoke(bot, wrong, f';blitz duel {action}')
        for args in ('award A', 'award AB Bob', 'award Z Bob', 'award A Carol',
                     f'award A <@{THIRD}>', 'void A Bob', 'restore A', 'void B', 'award B Bob'):
            with pytest.raises(commands.CommandInvokeError):
                await harness.invoke(bot, here, f';blitz duel {args}')
        assert cog.store.get(m.id) == m and not cog.store.pending_feed()
        await harness.invoke(bot, here, ';blitz mod help')
        assert ';blitz duel award A @player' in here.sent[-1][1]['embed'].description


async def test_correct_previous_and_restore_original_after_restart(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        cog.api.history.return_value = [submit(m, 'Alice', 1022, 42)]
        monkeypatch.setattr('time.time', lambda: 1030)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        await cog.publish_feed()
        solved = cog.store.get(m.id)
        original = solved.events[0]
        await harness.invoke(bot, here, f';blitz duel award a <@!{OTHER}>', user_id=THIRD)
        updated = cog.store.get(m.id)
        assert updated.next_at == solved.next_at and updated.ends_at == solved.ends_at
        assert judge.scores(updated) == {'blue': 0, 'red': 2}
        assert updated.tiles[0].owner == 'red' and 'Bob won A' in text(board.view)
        assert updated.context['rulings'][0]['actor'] == THIRD
        assert 'submission_id' not in updated.events[0]
        assert 'Moderator award' in str(display.details(updated).to_dict())
        assert 'mod' in board.view.standings.text()
        thread.send = AsyncMock()
        await cog.publish_feed()
        post = thread.send.await_args.kwargs
        assert post['file'].filename == 'standings.png'
        assert 'Alice → Bob' in post['content'] and '**AC**' not in post['content']
        assert not post['allowed_mentions'].to_dict()['parse']
        with pytest.raises(commands.CommandInvokeError, match='already'):
            await harness.invoke(bot, here, ';blitz duel award A red')
        await slash(bot, here, 'mod', action='void', problem='A')
        assert 'Problem A voided' in text(board.view)
        assert 'void' in board.view.standings.text()
        assert 'Voided by a moderator' in str(display.details(cog.store.get(m.id)).to_dict())
        assert cog.store.get(m.id).next_at == solved.next_at

    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        staff(monkeypatch, 'Admin')
        monkeypatch.setattr('time.time', lambda: 1090)
        await cog.service.tick()
        opened = cog.store.get(m.id)
        assert len(opened.tiles) == 2
        cog.api.history.return_value = [submit(opened, 'Bob', 1095, 43, 'TESTING')]
        monkeypatch.setattr('time.time', lambda: 1100)
        await cog.service.tick()
        waiting = cog.store.get(m.id)
        await harness.invoke(bot, here, ';blitz mod restore A')
        restored = cog.store.get(m.id)
        assert restored.tiles[0].owner == 'blue' and restored.events == [original]
        assert judge.scores(restored) == {'blue': 2, 'red': 0}
        assert restored.tiles[1] == waiting.tiles[1] and restored.ends_at == waiting.ends_at
        assert restored.context['queued_attempts'] == waiting.context['queued_attempts']
        assert restored.context['pending_at'] == 1095 and restored.next_at is None
        assert len(restored.context['rulings']) == 3 and restored.feed_events == 1
        assert all('**AC**' not in row[-1] for row in cog.store.pending_feed())


async def test_close_current_during_pause_then_score_next_normally(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        monkeypatch.setattr('time.time', lambda: 1030)
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 40, 'TESTING')]
        await cog.service.tick()
        await harness.invoke(bot, here, ';blitz duel pause')
        monkeypatch.setattr('time.time', lambda: 5000)
        await slash(bot, here, 'mod', action='award', problem='A', player='Bob')
        held = cog.store.get(m.id)
        assert timing.paused(held) and held.next_at == 1090
        assert 'queued_attempts' not in held.context and 'pending_at' not in held.context
        assert not any('Running' in row[-1] or '**AC**' in row[-1] for row in cog.store.pending_feed())
        assert 'Paused by a moderator' in text(board.view)
        assert held.feed_events == 1 and len(held.tiles) == 1
        await harness.invoke(bot, here, ';blitz duel resume')
        assert cog.store.get(m.id).next_at == 5060
        monkeypatch.setattr('time.time', lambda: 5060)
        await cog.service.tick()
        opened = cog.store.get(m.id)
        assert judge.current(opened).available_at == 5060
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 40), submit(opened, 'Alice', 5070, 41)]
        monkeypatch.setattr('time.time', lambda: 5075)
        await cog.service.tick()
        updated = cog.store.get(m.id)
        assert judge.scores(updated) == {'blue': 3, 'red': 2}
        assert updated.events[1]['submission_id'] == 41
        assert sum('**AC**' in row[-1] for row in cog.store.pending_feed()) == 1


async def test_void_current_closes_vote_and_zero_break_preflights(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        m.blitz['pause'] = 0
        cog.store.save(m)
        await buttons(board.view)['Reroll'].callback(click())
        here = command_channel(thread.id)
        staff(monkeypatch)
        seen = next(p for p in m.reserve if p.rating == m.blitz['ratings'][1])
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 1, problem=seen)]
        monkeypatch.setattr('time.time', lambda: 1030)
        await harness.invoke(bot, here, ';blitz duel void A')
        if m.id in cog._transitions:
            await asyncio.wait_for(cog._transitions[m.id][1], 1)
        saved = cog.store.get(m.id)
        assert not cog.duel_votes and saved.ends_at == m.ends_at
        assert len(saved.tiles) == 2 and saved.tiles[1].problem != seen
        assert saved.events[0]['action'] == 'void' and not saved.tiles[0].owner
        assert sum(judge.scores(saved).values()) == 0
        assert sum('[Problem B]' in row[-1] for row in cog.store.pending_feed()) == 1
        with pytest.raises(commands.CommandInvokeError, match='No original'):
            await harness.invoke(bot, here, ';blitz duel restore A')
        await harness.invoke(bot, here, ';blitz duel award A blue')
        assert judge.scores(cog.store.get(m.id)) == {'blue': 2, 'red': 0}


@pytest.mark.parametrize('last, winner', [('award B blue', 'blue'), ('void B', 'red')])
async def test_final_ruling_settles_once_and_preserves_history(monkeypatch, tmp_path, last, winner):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        m.blitz = dict(pause=60, ratings=m.blitz['ratings'][:2], points=[6, 9])
        judge.apply(m, [submit(m, 'Alice', 1022, 5)], 1030, 0, 1030)
        assert judge.open_after_break(m, 1090)
        cog.store.save(m, feed=display.score_feed(m))
        monkeypatch.setattr('time.time', lambda: 1100)
        await harness.invoke(bot, here, ';blitz duel award A bob')
        await harness.invoke(bot, here, ';blitz duel pause')
        monkeypatch.setattr('time.time', lambda: 1200)
        await harness.invoke(bot, here, f';blitz duel {last}')
        await cog.competition_runtime.tick()
        done = cog.store.get(m.id)
        assert done.winner == winner and done.state == 'finished'
        assert done.context['result']['winner'] == winner
        assert timing.elapsed(done, done.starts_at, done.finished_at) == 77
        assert 'wins' in text(board.view) and board.view.standings.render()
        assert cog.store.rating(1, 3, 'blitz')['games'] == 1
        assert ('9–6' if winner == 'blue' else '0–6') in history_line(done, 3)
        assert sum(row[-1] == display.final_line(done) for row in cog.store.pending_feed()) == 1
        assert sum(row[-1].startswith(rulings.PREFIX) for row in cog.store.pending_feed()) == 2
        stats = duels.records(cog.store, 1, OTHER)
        assert tables.stats(stats).rows[0] == ('A', '1/1', '100.0%', '—')
        assert ('B' in stats) == (winner == 'blue')
        with pytest.raises(commands.CommandInvokeError, match='not active'):
            await harness.invoke(bot, here, ';blitz duel award A Alice')
        assert cog.store.get(m.id) == done


async def test_void_entire_lineup_and_fractional_clock(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = command_channel(thread.id)
        staff(monkeypatch)
        m.blitz = dict(pause=60, ratings=m.blitz['ratings'][:2], points=[2, 3])
        cog.store.save(m)
        monkeypatch.setattr('time.time', lambda: 1020.7)
        await harness.invoke(bot, here, ';blitz duel void A')
        saved = cog.store.get(m.id)
        assert saved.next_at == 1081 and saved.ends_at == m.ends_at + 1
        assert timing.elapsed(saved, m.starts_at, 1081) == 65
        monkeypatch.setattr('time.time', lambda: 1081)
        await cog.service.tick()
        monkeypatch.setattr('time.time', lambda: 1091.3)
        await harness.invoke(bot, here, ';blitz duel void B')
        done = cog.store.get(m.id)
        assert done.state == 'finished' and done.winner is None
        assert timing.elapsed(done, done.starts_at, done.finished_at) == 75
        assert 'No scored problems' in duels.stats_card(cog.store, 1, SimpleNamespace(id=3, display_name='Alice')).description
