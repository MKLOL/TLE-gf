"""Duel actions use the same match locks and judge as live Discord interactions."""
import asyncio
from types import SimpleNamespace

import discord
import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD, click, text
from blitz_tests.test_blitz import submit
from blitz_tests.test_standalone_blitz import prepare, send_review
from tle.blitz import display, duels, engine, judge, timing
from tle.blitz.board import BlitzBoard
from tle.blitz.feed import clock
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


def buttons(view):
    return {item.label: item for item in view.walk_children() if isinstance(item, discord.ui.Button)}


async def duel(bot, cog, channel, people, monkeypatch):
    await harness.invoke(bot, channel, ';blitz duel bob')
    await send_review(channel, people)
    run = cog.competition_runtime
    parent = run.bot.channels[2]
    await parent.messages[0].view.act(click(OTHER), 'accept')
    await run.tick()
    await cog.service.tick(on_blitz_update=cog.publish_pending)
    monkeypatch.setattr('time.time', lambda: 1015)
    await cog.service.tick(on_blitz_update=cog.publish_pending)
    await cog.publish_feed()
    game, = cog.store.live()
    return game, parent.messages[-1], run.bot.channels[game.channel_id]


@pytest.mark.parametrize('role', ['Admin', 'Moderator'])
async def test_pause_survives_restart_and_ignores_paused_submissions(monkeypatch, tmp_path, role):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, _ = await duel(bot, cog, channel, people, monkeypatch)
        pause = buttons(board.view)['Pause']
        monkeypatch.setattr('time.time', lambda: 1020)
        with pytest.raises(BlitzError, match='Moderator'):
            await pause.callback(click(THIRD, manager=False))
        staff = click(THIRD)
        staff.user.roles = [SimpleNamespace(name=role)]
        await pause.callback(staff)
        with pytest.raises(BlitzError, match='already paused'):
            await pause.callback(staff)
        monkeypatch.setattr('time.time', lambda: 4050)
        await cog.restore_boards()
        saved = cog.store.get(m.id)
        assert timing.paused(saved) and not display.playing(saved)
        assert 'Paused' in text(board.view) and '39:55 left' in text(board.view)
        assert 'Open ' not in str(board.view.to_components())
        assert not judge.due(saved, 4050)
        cog.api.history.reset_mock()
        await cog.service.tick()
        cog.api.history.assert_not_awaited()
        with pytest.raises(BlitzError, match='resume'):
            cog.competitions.resign(saved, OTHER)
        resume = buttons(board.view)['Resume']
        with pytest.raises(BlitzError, match='Moderator'):
            await resume.callback(click(manager=False))
        await resume.callback(staff)
        with pytest.raises(BlitzError, match='not paused'):
            await resume.callback(staff)
        saved = cog.store.get(m.id)
        assert saved.ends_at == m.ends_at + 3030 and 'Pause' in buttons(board.view)
        rows = [submit(saved, 'Bob', 1020, 10, 'WRONG_ANSWER'), submit(saved, 'Bob', 1024, 11),
                submit(saved, 'Alice', 4052, 12)]
        cog.api.history.return_value = rows
        monkeypatch.setattr('time.time', lambda: 4058)
        await cog.service.tick()
        saved = cog.store.get(m.id)
        assert saved.tiles[0].owner == 'blue' and not saved.tiles[0].blitz_wrong
        assert clock(saved, 4052) == '`00:07`' and saved.events[0]['solve_seconds'] == 7
        cog.competitions.resign(saved, OTHER)
        assert duels.records(cog.store, 1, 3)['A'] == [1, 1, 7, 1]
        assert 'Pause' not in buttons(BlitzBoard(cog, saved))


async def test_pause_freezes_break_even_for_delayed_ac(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, _ = await duel(bot, cog, channel, people, monkeypatch)
        rows = [submit(m, 'Bob', 1020, 8)]
        timing.pause(m, 1030)
        timing.resume(m, 1080)
        assert engine.apply_submissions(m, rows, 1085)
        assert m.next_at == 1145 and clock(m, 1020) == '`00:05`'
        timing.pause(m, 1090)
        timing.resume(m, 1110)
        assert m.next_at == 1165 and m.ends_at == 3500
        assert not judge.due(m, 1164) and judge.due(m, 1165)
        assert engine.apply_submissions(m, [], 1165)
        assert len(m.tiles) == 2 and m.tiles[-1].available_at == 1165
        assert clock(m, 1165) == '`01:05`'


def reply(thread, uid=OTHER):
    interaction = click(uid)
    interaction.channel_id = thread.id
    return interaction


async def test_board_actions_and_opponent_only_consent(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        controls = buttons(board.view)
        row, = [i for i in board.view.walk_children() if isinstance(i, discord.ui.ActionRow)]
        assert [i.label for i in row.children] == ['Reroll', 'Solves', 'Rules', 'Resign', 'Pause']
        assert controls['Resign'].style == discord.ButtonStyle.danger
        assert board.view.is_persistent()
        assert 'Resign' not in buttons(BlitzBoard(cog, m, snapshot=True))
        req = click()
        await controls['Resign'].callback(req)
        data = req.response.send_message.call_args.kwargs
        assert data['ephemeral'] and 'Resign' in data['embed'].title and cog.store.get(m.id).state == 'active'
        for label in ('Reroll', 'Resign'):
            with pytest.raises(BlitzError, match='player'):
                await controls[label].callback(click(THIRD))
        assert not thread.messages
        await controls['Reroll'].callback(click())
        vote_message, = thread.messages
        vote = vote_message.view
        assert 'reroll **A**' in vote_message.content
        assert f'<@{OTHER}>' in vote_message.content and '<@3>' in vote_message.content
        assert vote_message.allowed_mentions.to_dict() == {'users': [OTHER], 'parse': []}
        assert list(buttons(vote)) == ['Agree', 'Decline']
        assert not timing.paused(cog.store.get(m.id))
        with pytest.raises(BlitzError, match='already'):
            await controls['Reroll'].callback(click(OTHER))
        for actor in (reply(thread, 3), reply(thread, THIRD), click(OTHER)):
            with pytest.raises(BlitzError, match='other player'):
                await vote.agree.callback(actor)
        await vote.decline.callback(reply(thread))
        assert vote_message.view is None and 'declined' in vote_message.content
        assert cog.store.get(m.id) == m and not cog.duel_votes
        with pytest.raises(BlitzError, match='closed'):
            await vote.agree.callback(reply(thread))
        await harness.invoke(bot, channel, ';blitz skip', user_id=OTHER)
        assert thread.messages[-1].allowed_mentions.to_dict()['users'] == [3]
        await thread.messages[-1].view.on_timeout()
        assert not cog.duel_votes and 'expired' in thread.messages[-1].content
        assert cog.store.get(m.id) == m


async def test_approved_reroll_resumes_same_slot_and_ignores_old_submissions(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        stale = buttons(board.view)['Reroll']
        await stale.callback(click())
        vote = thread.messages[-1].view
        monkeypatch.setattr('time.time', lambda: 1050)
        await vote.agree.callback(reply(thread))
        assert thread.messages[-1].content == 'Reroll agreed. Finding a new **A**…'
        assert 'Finding a new problem A' in text(board.view) and 'Clock paused' in text(board.view)
        assert set(buttons(board.view)) == {'Rules', 'Solves'}
        assert not cog.duel_votes
        with pytest.raises(BlitzError, match='closed'):
            await vote.agree.callback(reply(thread))
        old = m.tiles[0].problem
        other = next(p for p in m.reserve if p.rating == old.rating)
        submissions = [submit(m, 'Alice', 1020, 1, 'WRONG_ANSWER'), submit(m, 'Alice', 1051, 2),
                       submit(m, 'Bob', 1040, 3, 'WRONG_ANSWER', other)]
        cog.api.history.reset_mock()
        cog.api.history.return_value = submissions
        await cog.service.tick()
        cog.api.history.assert_not_awaited()
        await cog.restore_boards()
        monkeypatch.setattr('time.time', lambda: 1059)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        new = cog.store.get(m.id)
        replacement = new.tiles[0]
        assert replacement.problem not in (old, other) and replacement.problem.rating == old.rating
        assert not new.events and len(new.tiles) == 1 and new.blitz == m.blitz
        assert new.ends_at == m.ends_at + 44 and replacement.available_at == 1059
        assert not replacement.blitz_wrong and not timing.paused(new)
        assert clock(new, 1059) == '`00:00`'
        assert replacement.problem.url in text(board.view) and old.url not in text(board.view)
        wrong, update = [line for *_, line in cog.store.pending_feed()]
        assert old.url in wrong and replacement.problem.url in update
        with pytest.raises(BlitzError, match='no longer open'):
            await stale.callback(click())
        submissions.extend([submit(m, 'Alice', 1060, 4), submit(new, 'Bob', 1062, 5)])
        monkeypatch.setattr('time.time', lambda: 1068)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        scored = cog.store.get(m.id)
        assert len(scored.events) == 1 and scored.events[0]['team'] == 'red'
        assert scored.events[0]['solve_seconds'] == 3 and scored.events[0]['points'] == 2
        assert clock(scored, 1062) == '`00:03`'
        assert 'Reroll' not in buttons(board.view) and 'Resign' in buttons(board.view)


async def test_skip_explains_a_pause_break_or_finished_duel(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        here = harness.Channel()
        here.id = thread.id
        await buttons(board.view)['Pause'].callback(click())
        with pytest.raises(commands.CommandInvokeError, match='Paused by a moderator'):
            await harness.invoke(bot, here, ';blitz skip')
        await buttons(board.view)['Resume'].callback(click())
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 1)]
        monkeypatch.setattr('time.time', lambda: 1025)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        with pytest.raises(commands.CommandInvokeError, match='Problem B opens <t:1085:R>'):
            await harness.invoke(bot, here, ';blitz skip')
        cog.competitions.resign(cog.store.get(m.id), OTHER)
        with pytest.raises(commands.CommandInvokeError, match='duel has ended'):
            await harness.invoke(bot, here, ';blitz skip')
        assert not cog.duel_votes and not thread.messages


async def test_repeated_replacements_refund_only_current_slot_even_after_pause(monkeypatch, tmp_path):
    from tle.blitz import duel_controls, reroll

    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, _, _ = await duel(bot, cog, channel, people, monkeypatch)
        judge.apply(m, [submit(m, 'Alice', 1020, 1)], 1030, 0, 1030)
        assert judge.open_after_break(m, 1090)
        left = m.ends_at - 1090
        timing.pause(m, 1100)
        timing.resume(m, 1120)
        for request, opened in ((1130, 1135), (1150, 1156)):
            old = judge.current(m).problem
            monkeypatch.setattr('time.time', lambda: request)
            duel_controls.begin_reroll(m)
            cog.store.save(m)
            monkeypatch.setattr('time.time', lambda: opened)
            assert await reroll.finish_reroll(cog.service, cog.store.get(m.id))
            m = cog.store.get(m.id)
            assert judge.current(m).problem != old
            assert m.ends_at - opened == left
            assert clock(m, opened) == '`01:05`'  # A and its break stay charged.
            assert clock(m, m.events[0]['time']) == '`00:05`'
            assert timing.excluded(m, opened - 1) and not timing.excluded(m, opened)


@pytest.mark.parametrize('case', ['ac', 'pending', 'same-rating', 'api', 'timeout', 'disconnect'])
async def test_approved_skip_never_discards_solves_or_strands_the_clock(monkeypatch, tmp_path, case):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        if case == 'same-rating':
            level = m.tiles[0].problem.rating
            m.blitz['ratings'][1] = level
            m.reserve = [next(p for p in m.reserve if p.rating == level)]
            cog.store.save(m)
            cog.api.problems.return_value = [m.tiles[0].problem] + m.reserve
        await buttons(board.view)['Reroll'].callback(click())
        monkeypatch.setattr('time.time', lambda: 1030)
        await thread.messages[-1].view.agree.callback(reply(thread))
        row = submit(m, 'Bob', 1029, 1, 'TESTING' if case == 'pending' else 'OK')
        if case in ('ac', 'pending'):
            cog.api.history.return_value = [row]
        elif case == 'disconnect':
            cog.api.history.side_effect = ConnectionResetError()
        elif case in ('api', 'timeout'):
            cog.api.history.side_effect = BlitzError('unavailable') if case == 'api' else TimeoutError()
        monkeypatch.setattr('time.time', lambda: 1040)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        saved = cog.store.get(m.id)
        assert saved.ends_at == m.ends_at + (11 if case == 'ac' else 10) and not timing.paused(saved)
        assert 'reroll' not in saved.context and saved.tiles[0].problem == m.tiles[0].problem
        if case == 'ac':
            assert saved.events[0]['team'] == 'red' and saved.next_at == 1100
            assert sum('**AC**' in line for *_, line in cog.store.pending_feed()) == 1
        else:
            assert not saved.events
            if case == 'pending':
                row['verdict'] = 'OK'
                monkeypatch.setattr('time.time', lambda: 1046)
                await cog.service.tick()
                assert cog.store.get(m.id).tiles[0].owner == 'red'


async def test_vote_closes_when_problem_solved(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        await buttons(board.view)['Reroll'].callback(click())
        vote = thread.messages[-1].view
        cog.api.history.return_value = [submit(m, 'Alice', 1018, 1)]
        monkeypatch.setattr('time.time', lambda: 1024)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert thread.messages[-1].view is None and not cog.duel_votes
        with pytest.raises(BlitzError, match='closed'):
            await vote.agree.callback(reply(thread))
        assert cog.store.get(m.id).events[0]['team'] == 'blue'


@pytest.mark.parametrize('uid', [3, OTHER])
async def test_resign_dispatch_and_confirmation_during_break(monkeypatch, tmp_path, uid):
    """Exercise the real discord.py dispatcher across edits, including the B → C break."""
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, _ = await duel(bot, cog, channel, people, monkeypatch)
        bot.add_view(board.view, message_id=board.id)
        for now, handle in [(1025, 'Bob'), (1085, None), (1100, 'Alice')]:
            monkeypatch.setattr('time.time', lambda: now)
            saved = cog.store.get(m.id)
            cog.api.history.return_value = [submit(saved, handle, now-5, now)] if handle else []
            await cog.service.tick(on_blitz_update=cog.publish_pending)
            bot._connection.store_view(board.view, board.id)

        monkeypatch.setattr('time.time', lambda: 1140)
        assert 'Problem C opens' in text(board.view)
        assert '3 – 2' in text(board.view)
        rows = [c for c in board.view.to_components()[0]['components'] if c['type'] == 1]
        row, = rows
        assert [c['label'] for c in row['components']] == ['Solves', 'Rules', 'Resign', 'Pause']
        assert all(not c['disabled'] for c in row['components'])
        resign = row['components'][2]
        assert resign['style'] == discord.ButtonStyle.danger.value
        req = click(uid, manager=False)
        req.message, req.data = board, {'custom_id': resign['custom_id'], 'component_type': 2}
        bot._connection._view_store.dispatch_view(2, resign['custom_id'], req)
        await asyncio.sleep(0)
        req.response.send_message.assert_awaited_once()
        data = req.response.send_message.call_args.kwargs
        assert data['ephemeral'] and cog.store.get(m.id).state == 'active'
        confirm = data['view']
        with pytest.raises(BlitzError, match='another player'):
            await confirm.resign.callback(click(THIRD))
        await confirm.resign.callback(click(uid, manager=False))
        done = cog.store.get(m.id)
        assert done.finish_reason == 'resignation' and done.state == 'finished'
        assert done.winner == ('red' if uid == 3 else 'blue')
        assert 'Resign' not in buttons(board.view)
        assert cog.store.rating(1, uid, 'blitz')['losses'] == 1
