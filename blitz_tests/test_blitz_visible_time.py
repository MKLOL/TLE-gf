"""The eligibility clock follows Discord's first visible board."""
import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from blitz_tests.helpers import text
from blitz_tests.test_blitz import submit
from blitz_tests.test_blitz_controls import duel
from blitz_tests.test_blitz_preplay_timeout import scheduled
from blitz_tests.test_standalone_blitz import prepare
from tle.blitz import timing


pytestmark = pytest.mark.asyncio


async def test_delayed_edit_protects_clock_and_rejects_unseen_solve(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        game, board, _ = await duel(bot, cog, channel, people, monkeypatch)
        now = [1025]
        monkeypatch.setattr('time.time', lambda: now[0])
        cog.api.history.return_value = [submit(game, 'Alice', 1020, 1)]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        timer = cog._transitions[game.id][1]
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)
        now[0] = 1080
        edit = board.edit

        async def slow(**kwargs):
            result = await edit(**kwargs)
            result.edited_at = datetime.fromtimestamp(1095, tz=timezone.utc)
            now[0] = 1098  # The response arrives after the edit is visible.
            return result

        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', slow)
            await cog.service.tick(on_blitz_update=cog.publish_pending)
        saved = cog.store.get(game.id)
        assert saved.tiles[-1].available_at == 1095 and saved.ends_at == game.ends_at + 15
        assert not timing.delivering(saved)
        await cog.publish_pending()
        assert f'<t:{saved.ends_at}:R>' in text(board.view)
        assert not cog.store.pending_boards()
        cog.api.history.return_value = [submit(saved, 'Bob', 1085, 2), submit(saved, 'Alice', 1098, 3)]
        now[0] = 1104
        await cog.service.tick()
        assert [event['submission_id'] for event in cog.store.get(game.id).events] == [1, 3]


async def test_confirmed_first_link_survives_failed_refresh_and_setup_timeout(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, board = await scheduled(cog, rated=False)
        edit = board.edit

        async def lost_reply(**kwargs):
            await edit(**kwargs)
            board.edited_at = datetime.fromtimestamp(1001, tz=timezone.utc)
            raise TimeoutError()

        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', lost_reply)
            await cog.service.tick(on_blitz_update=cog.publish_pending)
        saved = cog.store.get(game.id)
        assert timing.delivering(saved) and saved.tiles[-1].problem.url in text(board.view)
        monkeypatch.setattr('time.time', lambda: 1610)
        monkeypatch.setattr(board, 'edit', AsyncMock(side_effect=TimeoutError()))
        await cog.restore_boards()
        opened = cog.store.get(game.id)
        assert opened.state == 'active' and not timing.delivering(opened)
        assert opened.tiles[0].available_at == 1001
        assert 'setup_failed_since' not in opened.context
        cog.api.history.return_value = [submit(opened, 'Alice', 1020, 1)]
        await cog.service.tick()
        assert cog.store.get(game.id).events[0]['submission_id'] == 1


async def test_slow_countdown_edit_still_gives_fifteen_seconds(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, board = await scheduled(cog)
        edit = board.edit
        now = [1000]
        monkeypatch.setattr('time.time', lambda: now[0])

        async def slow(**kwargs):
            result = await edit(**kwargs)
            result.edited_at = datetime.fromtimestamp(1010, tz=timezone.utc)
            now[0] = 1011
            return result

        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', slow)
            await cog.service.tick(on_blitz_update=cog.publish_pending)
        await cog.publish_pending()
        assert cog.store.get(game.id).scheduled_at == 1025
        assert '<t:1025:R>' in text(board.view)
        assert not cog.store.pending_boards()
