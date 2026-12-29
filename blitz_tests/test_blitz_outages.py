"""One game's failed network requests cannot stop another game's judge."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from blitz_tests.test_blitz import game, submit
from blitz_tests.test_standalone_blitz import prepare
from tle.blitz import timing
from tle.blitz.codeforces import CodeforcesClient
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


async def test_stalled_history_does_not_stall_other_matches_or_repeat_reads(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        slow, fast = game(), game()
        fast.channel_id = 7
        for player in fast.teams.values():
            player.players[0].handle += '2'
        for match in (slow, fast):
            match.context['kind'] = 'challenge'
            cog.store.create(match)
        started, release = asyncio.Event(), asyncio.Event()

        async def history(handle, since):
            if handle == 'Alice':
                started.set()
                await release.wait()
                raise TimeoutError()
            if handle == 'Bob2':
                return [submit(fast, handle, 1010, 21)]
            return []

        monkeypatch.setattr('time.time', lambda: 1016)
        cog.api.history.side_effect = history
        cog._restore_pending = False
        cog.competition_runtime.tick = AsyncMock(side_effect=RuntimeError('Discord unavailable'))
        cog.publish_pending = AsyncMock()
        cog.publish_feed = AsyncMock()
        await cog.judge_loop()
        first = cog._game_tasks.copy()
        await asyncio.wait_for(started.wait(), 1)
        await asyncio.wait_for(first[fast.id], 1)
        assert cog.store.get(fast.id).tiles[0].owner == 'red'
        await cog.judge_loop()
        assert cog._game_tasks == {slow.id: first[slow.id]}
        assert cog.api.history.await_count == 3
        release.set()
        await first[slow.id]
        assert 'Retrying' in cog.store.get(slow.id).last_error
        assert not cog._game_tasks
        cog.poll_blitz()
        assert not cog._game_tasks
        monkeypatch.setattr('time.time', lambda: 1026)
        cog.api.history.side_effect = [[submit(slow, 'Alice', 1008, 1)], []]
        cog.poll_blitz()
        await cog._game_tasks[slow.id]
        recovered = cog.store.get(slow.id)
        assert not recovered.last_error and len(recovered.events) == 1
        assert recovered.events[0]['time'] == 1008
        assert all(call.kwargs['since'] == 1000 for call in cog.api.history.await_args_list)


async def test_stalled_http_response_does_not_hold_the_pacing_lock():
    first, release = asyncio.Event(), asyncio.Event()

    class Response:
        status = 200

        def __init__(self, handle):
            self.handle = handle

        async def __aenter__(self):
            if self.handle == 'Alice':
                first.set()
                await release.wait()
            return self

        async def __aexit__(self, *exc):
            pass

        async def json(self):
            return dict(status='OK', result=[])

    session = SimpleNamespace(get=lambda url, params: Response(params['handle']))
    api = CodeforcesClient(session=session, pace=0.01)
    slow = asyncio.create_task(api.history('Alice'))
    try:
        await asyncio.wait_for(first.wait(), 1)
        assert await asyncio.wait_for(api.history('Bob'), 1) == []
        assert not slow.done()
    finally:
        release.set()
        await slow


@pytest.mark.parametrize('page', [None, {}, [None], [{}], [{'id': 1}]])
async def test_invalid_history_is_never_treated_as_zero_attempts(page):
    api = CodeforcesClient()
    api.query = AsyncMock(return_value=page)
    with pytest.raises(BlitzError, match='Retrying'):
        await api.history('Alice', since=1000)


async def test_solve_discovered_after_outage_still_leaves_a_playable_break(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m = game()
        m.context['kind'] = 'challenge'
        cog.store.create(m)
        monkeypatch.setattr('time.time', lambda: 3500)
        cog.api.history.return_value = [submit(m, 'Alice', 1100, 1)]
        await cog.service.tick()
        saved = cog.store.get(m.id)
        assert saved.state == 'active' and len(saved.events) == 1
        assert len(saved.tiles) == 1 and saved.next_at == 3560
        assert saved.ends_at - 3500 == m.ends_at - 1100
        assert saved.context['pauses'] == [[1100, 3500]]
        monkeypatch.setattr('time.time', lambda: 3560)
        await cog.service.tick()
        opened = cog.store.get(m.id)
        assert opened.tiles[-1].available_at == 3560
        assert opened.ends_at - 3560 == m.ends_at - 1160


async def test_zero_break_recovery_after_missed_deadline(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        m = game(pause=0)
        m.context['kind'] = 'challenge'
        cog.store.create(m)
        monkeypatch.setattr('time.time', lambda: 3500)
        cog.api.history.return_value = [submit(m, 'Alice', 1100, 1)]
        await cog.service.tick()
        saved = cog.store.get(m.id)
        assert saved.state == 'active' and len(saved.tiles) == 2
        assert saved.tiles[-1].available_at == 3500
        assert saved.ends_at - 3500 == m.ends_at - 1100
        assert saved.context['pauses'] == [[1100, 3500]]


async def test_late_solve_does_not_credit_a_moderator_pause_twice(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        m = game(pause=0)
        m.context['kind'] = 'challenge'
        deadline = m.ends_at
        timing.pause(m, 1120)
        timing.resume(m, 1250)
        cog.store.create(m)
        monkeypatch.setattr('time.time', lambda: 1260)
        cog.api.history.return_value = [submit(m, 'Alice', 1100, 1)]
        await cog.service.tick()
        saved = cog.store.get(m.id)
        assert saved.ends_at == deadline + 160
        assert saved.context['pauses'] == [[1100, 1260]]
        assert timing.elapsed(saved, saved.starts_at, 1260) == 100
        assert saved.events[0]['solve_seconds'] == 100


async def test_full_break_starts_when_earlier_pending_submission_is_resolved(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        m = game(pause=30)
        m.context['kind'] = 'challenge'
        cog.store.create(m)
        first = submit(m, 'Alice', 1010, 1, 'TESTING')
        second = submit(m, 'Bob', 1015, 2)
        cog.api.history.return_value = [first, second]
        monkeypatch.setattr('time.time', lambda: 1025)
        await cog.service.tick()
        assert not cog.store.get(m.id).events
        first['verdict'] = 'WRONG_ANSWER'
        monkeypatch.setattr('time.time', lambda: 1110.25)
        await cog.service.tick()
        waiting = cog.store.get(m.id)
        assert waiting.events[0]['time'] == 1015 and waiting.events[0]['team'] == 'red'
        assert waiting.next_at == 1141 and waiting.ends_at == m.ends_at + 96
        assert len(waiting.tiles) == 1 and timing.elapsed(waiting, 1000, 1111) == 15
        monkeypatch.setattr('time.time', lambda: 1140.99)
        await cog.service.tick()
        assert cog.store.get(m.id) == waiting
        monkeypatch.setattr('time.time', lambda: 1141)
        await cog.service.tick()
        opened = cog.store.get(m.id)
        assert opened.tiles[1].available_at == 1141 and opened.ends_at == waiting.ends_at
        assert timing.elapsed(opened, 1000, 1141) == 45
        cog.api.history.return_value = [submit(opened, 'Alice', 1148, 3)]
        monkeypatch.setattr('time.time', lambda: 1154)
        await cog.service.tick()
        saved = cog.store.get(m.id)
        assert saved.events[1]['solve_seconds'] == 7
        assert timing.elapsed(saved, 1000, saved.events[1]['time']) == 52


async def test_clock_rolls_back_at_ac_even_when_break_outlasts_match(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        match = game(minutes=10)
        match.context['kind'] = 'challenge'
        cog.store.create(match)
        # A submit with 30 seconds left takes 90 seconds to judge.
        monkeypatch.setattr('time.time', lambda: 1660)
        cog.api.history.side_effect = [[submit(match, 'Alice', 1570, 1)], []]
        await cog.service.tick()
        saved = cog.store.get(match.id)
        assert saved.state == 'active' and saved.ends_at == 1690
        assert saved.next_at == 1720 and saved.events[0]['time'] == 1570
        assert timing.elapsed(saved, saved.starts_at, 1660) == 570
        monkeypatch.setattr('time.time', lambda: 1690)
        await cog.service.tick()
        finished = cog.store.get(match.id)
        assert finished.state == 'finished' and finished.winner == 'blue'
        assert len(finished.tiles) == 1 and finished.finished_at == 1690
        assert cog.api.history.await_count == 2
