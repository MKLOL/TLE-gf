"""Real Discord handlers and saved game revisions, with simulated network failures."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import discord
import pytest

from blitz_tests.helpers import click, text
from blitz_tests.test_blitz import submit
from blitz_tests.test_blitz_controls import buttons, duel, reply
from blitz_tests.test_standalone_blitz import prepare
from tle.blitz import display, judge, timing
from tle.blitz.model import BlitzError
from tle.blitz.store import BlitzStore

pytestmark = pytest.mark.asyncio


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
        assert not timing.delivering(m)
        clock = [1025]
        monkeypatch.setattr('time.time', lambda: clock[0])
        cog.api.history.return_value = [submit(m, 'Alice', 1020, 1)]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert 'Problem B opens' in text(board.view)
        timer = cog._transitions[m.id][1]
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)
        clock[0] = 1080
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
        assert saved.ends_at == m.ends_at + 50 and saved.context['pauses'] == [[1080, 1130]]
        assert problem.url in text(board.view)
        await cog.restore_boards()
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
        await buttons(board.view)['Skip'].callback(click())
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
        assert replacement.ends_at == m.ends_at + 20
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
        monkeypatch.setattr('time.time', lambda: 1080)
        edit = board.edit

        async def lost_ack(**kwargs):
            await edit(**kwargs)
            board.edited_at = datetime.fromtimestamp(1080.4, tz=timezone.utc)
            raise TimeoutError()

        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', lost_ack)
            await cog.service.tick(on_blitz_update=cog.publish_pending)
        visible = cog.store.get(m.id)
        assert timing.delivering(visible) and visible.tiles[-1].problem.url in text(board.view)
        monkeypatch.setattr('time.time', lambda: 1100)
        await cog.restore_boards()
        saved = cog.store.get(m.id)
        assert saved.tiles[-1].available_at == 1080 and saved.ends_at == m.ends_at
        cog.api.history.return_value = [submit(saved, 'Alice', 1084, 2)]
        await cog.service.tick()
        assert [e['submission_id'] for e in cog.store.get(m.id).events] == [1, 2]


async def test_restart_only_delivers_unpublished_results(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, board, _ = await duel(bot, cog, channel, people, monkeypatch)
        cog.competitions.resign(game, 3)
        edit = AsyncMock(wraps=board.edit)
        monkeypatch.setattr(board, 'edit', edit)
        await cog.restore_boards()
        edit.assert_awaited_once()
        assert not cog.store.pending_boards()
        await cog.restore_boards()
        edit.assert_awaited_once()
