"""Clock requests use the live board, opponent-only thread votes and saved match time."""
import asyncio

import pytest

from blitz_tests.helpers import OTHER, THIRD, click, text
from blitz_tests.test_blitz import submit
from blitz_tests.test_blitz_controls import buttons, duel, reply
from blitz_tests.test_standalone_blitz import prepare
from tle.blitz import timing
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


async def test_only_opponent_can_approve_clock_and_late_resume(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        pause = buttons(board.view)['Pause']
        player = click(manager=False)
        await pause.callback(player)
        assert player.followup.send.await_args.kwargs['ephemeral']
        request, = thread.messages
        assert 'pause' in request.content and 'keeps running' in request.content
        assert f'<@{OTHER}>' in request.content and '<@3>' in request.content
        assert request.allowed_mentions.to_dict() == {'users': [OTHER], 'parse': []}
        vote = request.view
        assert list(buttons(vote)) == ['Agree', 'Decline']
        for wrong in (reply(thread, 3), reply(thread, THIRD), click(OTHER)):
            with pytest.raises(BlitzError, match='other player'):
                await vote.agree.callback(wrong)
        for button in (pause, buttons(board.view)['Reroll']):
            with pytest.raises(BlitzError, match='already'):
                await button.callback(click(manager=False))
        assert len(thread.messages) == 1 and cog.store.get(m.id) == m
        monkeypatch.setattr('time.time', lambda: 1030)
        await vote.agree.callback(reply(thread))
        assert request.view is None and 'Duel paused' in request.content
        assert cog.store.get(m.id).context['paused_at'] == 1030
        assert 'Resume' in buttons(board.view) and 'Pause' not in buttons(board.view)
        with pytest.raises(BlitzError, match='closed'):
            await vote.agree.callback(reply(thread))
        # A player pause still belongs to the players after restoring the board,
        # even when the original (unadjusted) match deadline has passed.
        monkeypatch.setattr('time.time', lambda: 4100)
        await cog.restore_boards()
        resume = buttons(board.view)['Resume']
        await resume.callback(click(OTHER, manager=False))
        request = thread.messages[-1]
        assert 'stays paused' in request.content and 'resume' in request.content
        assert request.allowed_mentions.to_dict() == {'users': [3], 'parse': []}
        await request.view.decline.callback(reply(thread, 3))
        assert request.view is None and timing.paused(cog.store.get(m.id))
        await resume.callback(click(OTHER, manager=False))
        monkeypatch.setattr('time.time', lambda: 4105)
        await thread.messages[-1].view.agree.callback(reply(thread, 3))
        saved = cog.store.get(m.id)
        assert not timing.paused(saved) and 'player_pause' not in saved.context
        assert saved.ends_at == m.ends_at + 3075 and saved.context['pauses'] == [[1030, 4105]]
        assert 'Pause' in buttons(board.view) and 'Resume' not in buttons(board.view)


async def test_matching_board_clicks_freeze_and_resume_break_once(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        monkeypatch.setattr('time.time', lambda: 1025)
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 1)]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert cog.store.get(m.id).next_at == 1085
        for label, now in [('Pause', 1030), ('Resume', 1120)]:
            monkeypatch.setattr('time.time', lambda: now)
            button = buttons(board.view)[label]
            await asyncio.gather(*(button.callback(click(uid, manager=False)) for uid in (3, OTHER)))
            assert not cog.duel_votes and thread.messages[-1].view is None
            assert timing.paused(cog.store.get(m.id)) == (label == 'Pause')
        assert len(thread.messages) == 2
        saved = cog.store.get(m.id)
        assert saved.ends_at == m.ends_at + 95 and saved.next_at == 1175
        assert cog._transitions[m.id][0][1] == 1175


async def test_timeout_solve_and_staff_override_cancel_pending_request(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        pause = buttons(board.view)['Pause']
        await pause.callback(click(manager=False))
        await thread.messages[-1].view.on_timeout()
        assert 'expired' in thread.messages[-1].content and cog.store.get(m.id) == m
        await pause.callback(click(manager=False))
        vote = thread.messages[-1].view
        monkeypatch.setattr('time.time', lambda: 1025)
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 1)]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        with pytest.raises(BlitzError, match='closed'):
            await vote.agree.callback(reply(thread))
        assert not timing.paused(cog.store.get(m.id))
        await buttons(board.view)['Pause'].callback(click(manager=False))
        await buttons(board.view)['Pause'].callback(click(THIRD))
        assert not cog.duel_votes and thread.messages[-1].view is None
        assert 'Paused by a moderator' in text(board.view)
        with pytest.raises(BlitzError, match='Moderator'):
            await buttons(board.view)['Resume'].callback(click(OTHER, manager=False))
        assert timing.paused(cog.store.get(m.id)) and not cog.duel_votes
        await buttons(board.view)['Resume'].callback(click(THIRD))
        assert not timing.paused(cog.store.get(m.id))
