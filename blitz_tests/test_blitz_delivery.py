"""Real Discord handlers and saved game revisions, with simulated network failures."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import discord
import pytest

from blitz_tests.helpers import OTHER, click, text
from blitz_tests.test_blitz import submit
from blitz_tests.test_blitz_controls import buttons, duel, reply
from blitz_tests.test_blitz_preplay_timeout import scheduled
from blitz_tests.test_standalone_blitz import prepare
from tle.blitz import display, judge, timing
from tle.blitz.model import BlitzError
from tle.blitz.store import BlitzStore

pytestmark = pytest.mark.asyncio


async def test_first_problem_pings_both_players_once_after_board_is_visible(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, board = await scheduled(cog)
        thread = bot.get_channel(game.channel_id)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert not cog.store.pending_feed() and not thread.messages
        monkeypatch.setattr('time.time', lambda: 1015)
        await cog.service.tick()
        opening = cog.store.get(game.id)
        url = opening.tiles[0].problem.url
        assert timing.delivering(opening) and url not in text(board.view)
        await cog.publish_feed()
        assert not thread.messages
        await cog.publish_pending()
        assert url in text(board.view)
        await cog.publish_feed()
        await cog.restore_boards()
        await cog.publish_feed()
        notice, = thread.messages
        assert notice.content == f'**[Problem A](<{url}>)** is open.  <@3> <@{OTHER}>'
        assert notice.allowed_mentions.to_dict() == {'users': [3, OTHER], 'parse': []}
        assert not cog.store.pending_feed()


async def test_feed_nonce_is_short_unique_and_stable_on_retry(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        error = discord.HTTPException(SimpleNamespace(status=503, reason='Unavailable'), 'Retry')
        thread.send = AsyncMock(side_effect=[error, None, None])
        cog.store.save(cog.store.get(game.id), publish=False, feed=['first', 'second'])
        await cog.publish_feed()
        assert len(cog.store.pending_feed()) == 2
        cog._publish_retry_at.clear()
        await cog.publish_feed()
        attempts = thread.send.await_args_list
        assert [call.args[0] for call in attempts] == ['first', 'first', 'second']
        first, retry, second = [call.kwargs['nonce'] for call in attempts]
        assert first == retry and first != second
        assert max(len(first), len(second)) <= 25
        assert not cog.store.pending_feed()


async def test_failed_reveal_survives_restart_and_charges_no_hidden_time(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        assert not timing.delivering(m) and not cog.store.pending_feed()
        thread.send = AsyncMock()
        clock = [1025]
        monkeypatch.setattr('time.time', lambda: clock[0])
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 1)]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert 'Problem B opens' in text(board.view)
        await cog.publish_feed()
        thread.send.assert_awaited_once()
        assert '**AC**' in thread.send.await_args.kwargs['content']
        assert thread.send.await_args.kwargs['file'].filename == 'standings.png'
        thread.send.reset_mock()
        timer = cog._transitions[m.id][1]
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)
        clock[0] = 1085
        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', AsyncMock(side_effect=TimeoutError()))
            await cog.service.tick(on_blitz_update=cog.publish_pending)
            blocked = cog.store.get(m.id)
            problem = blocked.tiles[-1].problem
            assert timing.delivering(blocked) and not display.playing(blocked)
            # An old confirmation must not finalize an undisclosed problem.
            with pytest.raises(BlitzError, match='board to update'):
                cog.competitions.resign(blocked, 3)
            assert problem.url not in str(display.details(blocked).to_dict())
            assert problem.url not in text(board.view)
            await cog.publish_feed()
            thread.send.assert_not_awaited()
            assert not judge.due(blocked, m.ends_at + 1)
            clock[0] = 1100
            cog._publish_retry_at.clear()
            await cog.publish_pending()
            assert cog.store.get(m.id) == blocked
        cog._publish_retry_at.clear()
        cog.store.close()
        db = BlitzStore(tmp_path / 'blitz.db')
        db.track_reveals = True
        cog.store = cog.service.store = cog.competitions.store = db
        clock[0] = 1130
        await cog.restore_boards()
        saved = db.get(m.id)
        assert not timing.delivering(saved) and not db.pending_boards()
        assert saved.tiles[-1].problem == problem and saved.tiles[-1].available_at == 1130
        assert saved.ends_at == m.ends_at + 50 and saved.context['pauses'] == [[1020, 1025], [1085, 1130]]
        assert problem.url in text(board.view)
        await cog.publish_feed()
        await cog.restore_boards()
        await cog.publish_feed()
        thread.send.assert_awaited_once()
        notice = thread.send.await_args
        assert f'**[Problem B](<{problem.url}>)** is open.' in notice.args[0]
        assert '<@3>' in notice.args[0] and f'<@{OTHER}>' in notice.args[0]
        assert notice.kwargs['allowed_mentions'].to_dict() == {'users': [3, OTHER], 'parse': []}
        assert db.get(m.id).ends_at == saved.ends_at
        cog.api.history.return_value = [submit(saved, 'Bob', 1090, 2), submit(saved, 'Alice', 1132, 3)]
        clock[0] = 1140
        await cog.service.tick()
        assert [e['submission_id'] for e in db.get(m.id).events] == [1, 3]


async def test_retry_after_reroll_does_not_leak_problem_in_feed(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        await buttons(board.view)['Reroll'].callback(click())
        monkeypatch.setattr('time.time', lambda: 1030)
        await thread.messages[-1].view.agree.callback(reply(thread))
        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', AsyncMock(side_effect=TimeoutError()))
            patch.setattr('time.time', lambda: 1038)
            await cog.service.tick(on_blitz_update=cog.publish_pending)
            thread.send = AsyncMock()
            await cog.publish_feed()
            thread.send.assert_not_awaited()
            assert len(cog.store.pending_feed()) == 1
        monkeypatch.setattr('time.time', lambda: 1050)
        cog._publish_retry_at.clear()
        await cog.publish_pending()
        await cog.publish_feed()
        replacement = cog.store.get(m.id)
        assert replacement.tiles[-1].available_at == 1050
        assert replacement.ends_at - 1050 == m.ends_at - m.starts_at
        assert replacement.tiles[-1].problem.url in thread.send.await_args.args[0]
        assert not cog.store.pending_feed()


async def test_republishing_an_open_problem_never_adds_time(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        cog.api.history.return_value = [submit(m, 'Bob', 1020, 1, 'WRONG_ANSWER')]
        monkeypatch.setattr('time.time', lambda: 1025)
        await cog.service.tick()
        assert not timing.delivering(cog.store.get(m.id))
        monkeypatch.setattr('time.time', lambda: 1200)
        await cog.restore_boards()
        restored = cog.store.get(m.id)
        assert restored.ends_at == m.ends_at and restored.tiles[0].available_at == m.starts_at
        assert restored.tiles[0].blitz_wrong == {'red': 1}


async def test_successful_edit_followed_by_timeout_keeps_eligible_solve(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        monkeypatch.setattr('time.time', lambda: 1025)
        cog.api.history.return_value = [submit(m, 'Bob', 1020, 1)]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        timer = cog._transitions[m.id][1]
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)
        monkeypatch.setattr('time.time', lambda: 1085)
        edit = board.edit

        async def lost_ack(**kwargs):
            await edit(**kwargs)
            board.edited_at = datetime.fromtimestamp(1085.4, tz=timezone.utc)
            raise TimeoutError()

        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', lost_ack)
            await cog.service.tick(on_blitz_update=cog.publish_pending)
        visible = cog.store.get(m.id)
        assert timing.delivering(visible) and visible.tiles[-1].problem.url in text(board.view)
        monkeypatch.setattr('time.time', lambda: 1100)
        await cog.restore_boards()
        saved = cog.store.get(m.id)
        assert saved.tiles[-1].available_at == 1085 and saved.ends_at == m.ends_at + 5
        cog.api.history.return_value = [submit(saved, 'Alice', 1089, 2)]
        await cog.service.tick()
        assert [e['submission_id'] for e in cog.store.get(m.id).events] == [1, 2]


async def test_restart_only_delivers_unpublished_results(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        cog.competitions.resign(game, 3)
        edit = AsyncMock(wraps=board.edit)
        monkeypatch.setattr(board, 'edit', edit)
        await cog.restore_boards()
        edit.assert_awaited_once()
        assert not cog.store.pending_boards()
        await cog.publish_feed()
        await cog.restore_boards()
        await cog.publish_feed()
        edit.assert_awaited_once()
        result, = thread.messages
        assert 'wins by resignation' in result.content and result.content.endswith(f'<@3> <@{OTHER}>')
        assert result.allowed_mentions.to_dict() == {'users': [3, OTHER], 'parse': []}


async def test_draw_pings_both_on_retry_with_final_board(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        monkeypatch.setattr('time.time', lambda: game.ends_at + 5)
        cog.api.history.return_value = []
        await cog.service.tick()
        await cog.competition_runtime.settle_pending()
        thread.send = AsyncMock(side_effect=[TimeoutError(), None])
        await cog.publish_feed()
        cog._publish_retry_at.clear()
        await cog.publish_feed()
        await cog.publish_feed()
        first, retry = thread.send.await_args_list
        assert first.kwargs['nonce'] == retry.kwargs['nonce']
        for call in (first, retry):
            assert '**Draw**' in call.kwargs['content']
            assert call.kwargs['content'].endswith(f'<@3> <@{OTHER}>')
            assert call.kwargs['file'].filename == 'standings.png'
            assert call.kwargs['allowed_mentions'].to_dict() == {'users': [3, OTHER], 'parse': []}


async def test_exhausted_problem_pool_notifies_duelists_once(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, _, thread = await duel(bot, cog, channel, people, monkeypatch)
        game.reserve.clear()
        game.blitz['pause'] = 0
        cog.store.save(game, publish=False)
        cog.api.history.return_value = [submit(game, 'Alice', 1020, 1)]
        monkeypatch.setattr('time.time', lambda: 1030)
        await cog.service.tick()
        await cog.competition_runtime.settle_pending()
        cog.store.save(cog.store.get(game.id))
        await cog.publish_feed()
        solve, cancelled = thread.messages
        assert '**AC**' in solve.content and '<@' not in solve.content
        assert 'cancelled' in cancelled.content and cancelled.content.endswith(f'<@3> <@{OTHER}>')
        assert cancelled.allowed_mentions.to_dict() == {'users': [3, OTHER], 'parse': []}


@pytest.mark.parametrize('pause, observed', [(0, 1025), (60, 1100)])
async def test_opening_follows_ac_and_retry_skips_closed_problem(monkeypatch, tmp_path, pause, observed):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        m.blitz['pause'] = pause
        cog.store.save(m, publish=False)
        monkeypatch.setattr('time.time', lambda: observed)
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 1)]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        if pause:
            waiting = cog.store.get(m.id)
            assert waiting.next_at == observed + pause and len(waiting.tiles) == 1
            assert waiting.events[0]['time'] == 1020 and waiting.ends_at == m.ends_at + 80
            assert '00:05' in cog.store.pending_feed()[0][-1]
            monkeypatch.setattr('time.time', lambda: observed + pause)
            await cog.service.tick(on_blitz_update=cog.publish_pending)
        opened = cog.store.get(m.id)
        url = opened.tiles[1].problem.url
        assert url in text(board.view)
        thread.send = AsyncMock(side_effect=[None, TimeoutError()])
        await cog.publish_feed()
        solve, notice = thread.send.await_args_list
        assert '**AC**' in solve.kwargs['content'] and url in notice.args[0]
        assert solve.kwargs['file'].filename == 'standings.png'
        assert solve.kwargs['allowed_mentions'].to_dict() == notice.kwargs['allowed_mentions'].to_dict()
        assert len(cog.store.pending_feed()) == 1
        cog.competitions.resign(opened, 3)
        cog._publish_retry_at.clear()
        thread.send = AsyncMock()
        await cog.publish_feed()
        assert not cog.store.pending_feed()
        assert all(url not in str(call) for call in thread.send.await_args_list)
