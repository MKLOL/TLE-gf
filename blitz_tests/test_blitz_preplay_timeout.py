"""A committed game must not strand its players before the first board opens."""
import asyncio
from unittest.mock import AsyncMock

import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, runtime
from blitz_tests.test_blitz_controls import duel
from blitz_tests.test_blitz_queue_timeout import queue
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import timing
from tle.blitz.model import BlitzError
from tle.blitz.store import BlitzStore

pytestmark = pytest.mark.asyncio


async def scheduled(cog, rated=True):
    cog.store.track_reveals = True
    doc = queue(cog, rated)
    run = cog.competition_runtime
    await run.tick()
    game, = cog.store.live()
    assert cog.store.competition(doc['id'])['state'] == 'running'
    return game, run.bot.channels[2].messages[-1]


def reopen(cog, tmp_path):
    cog.store.close()
    fresh = BlitzStore(tmp_path / 'blitz.db')
    fresh.track_reveals = True
    cog.store = cog.service.store = cog.competitions.store = fresh
    cog.competition_runtime = runtime(cog.competitions, cog.competition_runtime.bot)
    cog._publish_retry_at.clear()


async def check_cancelled(cog, game, rated):
    saved = cog.store.get(game.id)
    assert saved.state == 'cancelled' and saved.finish_reason == 'setup-timeout'
    assert not saved.reserve and not saved.tiles
    assert {'setup_failed_since', 'duel_countdown', 'unpublished_problem'}.isdisjoint(saved.context)
    await cog.competition_runtime.settle_pending()
    await cog.competition_runtime.settle_pending()
    assert not cog.store.live() and not cog.store.unsettled_games()
    assert not cog.store.result_receipt(game.id)['rated']
    assert cog.store.competition(game.context['competition_id'])['state'] == 'cancelled'
    for uid in [3, OTHER] if rated else [3]:
        assert cog.store.rating(1, uid)['games'] == 0
        cog.competitions.require_available(1, [uid])


@pytest.mark.parametrize('rated', [True, False])
async def test_skip_during_setup_explains_retry_without_queuing_a_skip(monkeypatch, tmp_path, rated):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, _ = await scheduled(cog, rated)
        thread = harness.Channel()
        thread.id = game.channel_id
        cog.api.history.side_effect = BlitzError('Could not verify the submission history. Retrying shortly.')
        await cog.service.tick()
        waiting = cog.store.get(game.id)
        # A slow user.status read holds the game lock. Don't wait behind it or
        # redirect the original command to A once the board appears.
        async with cog.service.lock(game.guild_id, game.channel_id):
            with pytest.raises(commands.CommandInvokeError, match='Problem A.*submission history'):
                await asyncio.wait_for(harness.invoke(bot, thread, ';blitz skip'), 1)
        error = await slash(bot, thread, 'skip', expect_error=True)
        assert 'Retrying shortly' in error['embed'].description
        assert not cog.duel_votes and cog.store.get(game.id) == waiting
        cog.api.history.side_effect = None
        monkeypatch.setattr('time.time', lambda: 1010)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        if rated:
            with pytest.raises(commands.CommandInvokeError, match='Problem A.*<t:1025:R>'):
                await harness.invoke(bot, thread, ';blitz skip')
            monkeypatch.setattr('time.time', lambda: 1025)
            await cog.service.tick(on_blitz_update=cog.publish_pending)
        opened = cog.store.get(game.id)
        assert opened.state == 'active' and len(opened.tiles) == 1 and not opened.events
        assert not cog.duel_votes


@pytest.mark.parametrize('rated', [True, False])
async def test_repeated_selection_failure_releases_players_after_restart(monkeypatch, tmp_path, rated):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, _ = await scheduled(cog, rated)
        cog.api.history.side_effect = BlitzError('Unavailable')
        monkeypatch.setattr('time.time', lambda: 9000)
        await cog.service.tick()
        # Publishing a "retrying" status is not a successful selection.
        await cog.publish_pending()
        reopen(cog, tmp_path)
        monkeypatch.setattr('time.time', lambda: 9590)
        await cog.service.tick()
        saved = cog.store.get(game.id)
        assert saved.state == 'scheduled' and saved.context['setup_failed_since'] == 9000
        monkeypatch.setattr('time.time', lambda: 9600)
        await cog.service.tick()
        await check_cancelled(cog, game, rated)


@pytest.mark.parametrize('stage', ['countdown', 'duel', 'practice'])
async def test_discord_failure_uses_committed_game_and_survives_restart(monkeypatch, tmp_path, stage):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, board = await scheduled(cog, stage != 'practice')
        await cog.service.tick()
        if stage == 'duel':
            await cog.publish_pending()
            timer = cog._countdowns.pop(game.id)
            timer.cancel()
            await asyncio.gather(timer, return_exceptions=True)
            monkeypatch.setattr('time.time', lambda: 1015)
            await cog.service.tick()
        before = cog.store.get(game.id)
        monkeypatch.setattr(board, 'edit', AsyncMock(side_effect=TimeoutError()))
        monkeypatch.setattr('time.time', lambda: 9000)
        await cog.publish_pending()
        reopen(cog, tmp_path)
        monkeypatch.setattr('time.time', lambda: 9599)
        await cog.restore_boards()
        saved = cog.store.get(game.id)
        assert saved.context['setup_failed_since'] == 9000
        assert saved.scheduled_at == before.scheduled_at and saved.ends_at == before.ends_at
        assert saved.tiles == before.tiles
        if stage == 'countdown':
            assert saved.context['duel_countdown'] == 'ready'
        else:
            assert timing.delivering(saved)
        monkeypatch.setattr('time.time', lambda: 9600)
        await cog.restore_boards()
        await check_cancelled(cog, game, stage != 'practice')


async def test_retry_after_downtime_gets_a_fresh_grace_period_for_each_stage(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        game, board = await scheduled(cog)
        cog.api.problems.side_effect = [TimeoutError(), cog.api.problems.return_value]
        await cog.service.tick()
        monkeypatch.setattr('time.time', lambda: 2000)
        await cog.service.tick()
        assert 'setup_failed_since' not in cog.store.get(game.id).context
        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', AsyncMock(side_effect=TimeoutError()))
            await cog.publish_pending()
        assert cog.store.get(game.id).context['setup_failed_since'] == 2000
        monkeypatch.setattr('time.time', lambda: 3000)
        await cog.restore_boards()
        saved = cog.store.get(game.id)
        assert saved.scheduled_at == 3015 and 'setup_failed_since' not in saved.context
        timer = cog._countdowns.pop(game.id)
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)
        monkeypatch.setattr('time.time', lambda: 3015)
        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', AsyncMock(side_effect=TimeoutError()))
            await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert cog.store.get(game.id).context['setup_failed_since'] == 3015
        monkeypatch.setattr('time.time', lambda: 4015)
        await cog.restore_boards()
        saved = cog.store.get(game.id)
        assert saved.state == 'active' and saved.tiles[0].available_at == 4015
        assert 'setup_failed_since' not in saved.context and not timing.delivering(saved)


@pytest.mark.parametrize('stage', ['playing', 'paused', 'replacement'])
async def test_later_failures_never_expire_started_games(monkeypatch, tmp_path, stage):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        game, board, _ = await duel(bot, cog, channel, people, monkeypatch)
        if stage == 'paused':
            timing.pause(game, 1020)
        elif stage == 'replacement':
            game.context['replaced'] = [game.tiles[0].problem.name]
            game.tiles[0].problem = game.reserve.pop(0)
        cog.store.save(game)
        assert timing.delivering(cog.store.get(game.id)) == (stage == 'replacement')
        monkeypatch.setattr(board, 'edit', AsyncMock(side_effect=TimeoutError()))
        cog.api.history.side_effect = TimeoutError()
        for stamp in (1030, 2030):
            monkeypatch.setattr('time.time', lambda: stamp)
            await cog.service.tick()
            await cog.restore_boards()
            saved = cog.store.get(game.id)
            assert saved.state == 'active' and 'setup_failed_since' not in saved.context
