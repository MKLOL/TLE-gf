"""A missing Discord thread must not reserve players forever."""
from unittest.mock import AsyncMock

import pytest

from blitz_tests.helpers import OTHER, runtime, text
from blitz_tests.test_standalone_blitz import prepare
from tle.blitz import rules
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


def queue(cog, rated):
    if rated:
        doc = cog.competitions.invite(1, 2, 3, opponent=OTHER, rated=True, **rules.options())
        return cog.competitions.accept(1, doc['id'], OTHER)
    return cog.competitions.practice(1, 2, 3, 'D1', rules.options())


@pytest.mark.parametrize('rated', [False, True])
async def test_missing_channel_releases_players_without_results(monkeypatch, tmp_path, rated):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        doc = queue(cog, rated)
        run = cog.competition_runtime
        run.bot.channels.clear()
        # Even a long downtime before the first failure gets a full grace period.
        monkeypatch.setattr('time.time', lambda: 9000)
        await run.tick()
        users = [3, OTHER] if rated else [3]
        for uid in users:
            with pytest.raises(BlitzError, match='scheduled'):
                cog.competitions.require_available(1, [uid])

        # Replace all in-memory retry state. The deadline must survive a restart.
        monkeypatch.setattr('time.time', lambda: 9599)
        await runtime(cog.competitions, run.bot).tick()
        assert cog.store.competition(doc['id'])['state'] == 'queued'
        monkeypatch.setattr('time.time', lambda: 9600)
        await runtime(cog.competitions, run.bot).tick()
        saved = cog.store.competition(doc['id'])
        assert saved['state'] == saved['fixture']['state'] == 'cancelled'
        assert not cog.store.pending_competitions()
        assert not cog.store.get(doc['fixture']['game_id'])
        assert not cog.store.result_receipt(doc['fixture']['game_id'])
        for uid in users:
            cog.competitions.require_available(1, [uid])
            assert cog.store.rating(1, uid)['games'] == 0


@pytest.mark.parametrize('rated', [False, True])
async def test_existing_anchor_is_closed_once(monkeypatch, tmp_path, rated):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        doc = queue(cog, rated)
        run = cog.competition_runtime
        anchor = await run.announce(doc)
        monkeypatch.setattr(run, 'ensure_thread', AsyncMock(side_effect=BlitzError('Unavailable')))
        await run.tick()
        monkeypatch.setattr('time.time', lambda: 1600)
        run.retry_at.clear()
        await run.tick()
        await run.tick()
        assert 'cancelled' in (text(anchor.view) if rated else anchor.content).lower()
        assert len(run.bot.channels[2].messages) == 1
        assert not cog.store.pending_competitions()


async def test_successful_retry_after_downtime_still_starts(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        doc = queue(cog, True)
        run = cog.competition_runtime
        parent = run.bot.channels.pop(2)
        await run.tick()
        run.bot.channels[2] = parent
        monkeypatch.setattr('time.time', lambda: 1900)
        await runtime(cog.competitions, run.bot).tick()
        assert cog.store.competition(doc['id'])['state'] == 'running'
        assert cog.store.get(doc['fixture']['game_id']).state == 'scheduled'


async def test_crash_after_game_creation_never_cancels_game(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        doc = queue(cog, True)
        run = cog.competition_runtime
        run.bot.channels.clear()
        await run.tick()
        # Crash between inserting the game and advancing its competition.
        game = cog.competitions.make_game(doc, doc['fixture'], 77)
        monkeypatch.setattr('time.time', lambda: 1900)
        await runtime(cog.competitions, run.bot).tick()
        assert cog.store.competition(doc['id'])['state'] == 'queued'
        assert cog.store.get(game.id) == game
        with pytest.raises(BlitzError):
            cog.competitions.require_available(1, [3])
