"""Match deadlines are independent of the Codeforces sweep."""
import asyncio
import time

import pytest

from blitz_tests.helpers import click, text
from blitz_tests.test_blitz import submit
from blitz_tests.test_blitz_controls import buttons, duel, reply
from blitz_tests.test_standalone_blitz import prepare
from tle.blitz import timing, transitions
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


@pytest.fixture(autouse=True)
def simulated_clock(monkeypatch):
    async def wait(deadline):
        while time.time() < deadline:
            await asyncio.sleep(0)
    monkeypatch.setattr(transitions, 'wait_until', wait)


async def intermission(bot, cog, channel, people, monkeypatch):
    m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
    clock = [1025]
    monkeypatch.setattr('time.time', lambda: clock[0])
    cog.api.history.return_value = [submit(m, 'Alice', 1020, 2)]
    await cog.service.tick(on_blitz_update=cog.publish_pending)
    saved = cog.store.get(m.id)
    assert saved.next_at == 1085
    assert 'Problem B opens' in text(board.view)
    cog.api.history.reset_mock()
    cog.api.history.return_value = []
    return saved, board, clock


async def test_break_checks_early_and_opens_once_at_deadline(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, clock = await intermission(bot, cog, channel, people, monkeypatch)
        first, replacement = [p for p in m.reserve if p.rating == m.blitz['ratings'][1]][:2]
        reads = []
        checked = asyncio.Event()

        def history(handle, since):
            reads.append((handle, clock[0]))
            if len(reads) == 2:
                checked.set()
            return [submit(m, 'Alice', 1060, 4, problem=first)] if handle == 'Alice' else []

        cog.api.history.side_effect = history
        task = cog._transitions[m.id][1]
        clock[0] = 1080
        await asyncio.wait_for(checked.wait(), 1)
        assert reads == [('Alice', 1080), ('Bob', 1080)]
        assert len(cog.store.get(m.id).tiles) == 1 and replacement.url not in text(board.view)
        clock[0] = 1085
        await cog.service.tick()
        assert len(reads) == 2  # No concurrent poll, even at the deadline.
        await asyncio.wait_for(task, 1)
        saved = cog.store.get(m.id)
        assert saved.tiles[1].problem == replacement and saved.tiles[1].available_at == 1085
        assert replacement.url in text(board.view) and first.url not in text(board.view)
        assert saved.ends_at == m.ends_at and saved.next_at is None
        solve, notice = [line for *_, line in cog.store.pending_feed()]
        assert '**AC**' in solve and replacement.url in notice and first.url not in notice
        assert not cog._transitions and not cog.service.checking_breaks


async def test_pause_during_network_read_invalidates_the_timer(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, clock = await intermission(bot, cog, channel, people, monkeypatch)
        started = asyncio.Event()

        async def blocked(handle, since):
            started.set()
            await asyncio.Event().wait()

        cog.api.history.side_effect = blocked
        clock[0] = 1080
        task = cog._transitions[m.id][1]
        await asyncio.wait_for(started.wait(), 1)
        await asyncio.wait_for(buttons(board.view)['Pause'].callback(click()), 1)
        await asyncio.gather(task, return_exceptions=True)
        saved = cog.store.get(m.id)
        assert timing.paused(saved) and len(saved.tiles) == 1 and not cog.service.checking_breaks
        clock[0] = 1100
        cog.api.history.side_effect = None
        await buttons(board.view)['Resume'].callback(click())
        assert cog.store.get(m.id).next_at == 1105
        assert cog._transitions[m.id][0][1] == 1105


async def test_failed_preflight_and_restart_restore_playable_seconds(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, clock = await intermission(bot, cog, channel, people, monkeypatch)
        clock[0] = 1080
        cog.api.history.side_effect = [[], BlitzError('Offline')]
        await asyncio.wait_for(cog._transitions[m.id][1], 1)
        assert not cog.service.checking_breaks and m == cog.store.get(m.id)
        clock[0] = 1085
        cog.api.history.side_effect = BlitzError('Offline')
        await cog.service.tick()
        assert cog.store.get(m.id).last_error and len(cog.store.get(m.id).tiles) == 1
        clock[0] = m.ends_at + 90
        cog.api.history.side_effect = None
        await cog.restore_boards()
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        saved = cog.store.get(m.id)
        assert not saved.last_error and saved.state == 'active'
        assert saved.ends_at - clock[0] == m.ends_at - 1085
        assert saved.tiles[1].available_at == clock[0] and saved.tiles[1].problem.url in text(board.view)
        assert len(saved.events) == 1 and saved.context['pauses'] == [[1020, 1025], [1085, clock[0]]]
        assert len(cog.store.pending_feed()) == 1


async def test_agreed_skip_does_not_wait_for_another_judge_tick(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        m, board, thread = await duel(bot, cog, channel, people, monkeypatch)
        await buttons(board.view)['Reroll'].callback(click())
        monkeypatch.setattr('time.time', lambda: 1030)
        await thread.messages[-1].view.agree.callback(reply(thread))
        monkeypatch.setattr('time.time', lambda: 1033)
        await asyncio.wait_for(cog._transitions[m.id][1], 1)
        saved = cog.store.get(m.id)
        assert saved.tiles[0].problem != m.tiles[0].problem and saved.ends_at == m.ends_at + 18
        assert saved.tiles[0].problem.url in text(board.view)
        assert not cog._transitions and not saved.context.get('reroll')


async def test_skip_break_during_preflight_cannot_release_a_new_check(monkeypatch, tmp_path):
    from blitz_tests import command_harness as harness
    from blitz_tests.test_blitz_debug import staff

    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        cog.store.track_reveals = True
        m, board, clock = await intermission(bot, cog, channel, people, monkeypatch)
        staff(monkeypatch)
        thread = harness.Channel()
        thread.id, thread.parent_id = m.channel_id, m.context['board_channel']
        checking, cancelling, release_old = asyncio.Event(), asyncio.Event(), asyncio.Event()
        restarted, release_new = asyncio.Event(), asyncio.Event()

        async def history(handle, since):
            if not checking.is_set():
                checking.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelling.set()
                    await release_old.wait()
                    raise
            restarted.set()
            await release_new.wait()
            return []

        cog.api.history.side_effect = history
        old = cog._transitions[m.id][1]
        clock[0] = m.next_at - 5
        await asyncio.wait_for(checking.wait(), 1)
        await harness.invoke(bot, thread, ';blitz duel skip_break')
        await asyncio.wait_for(cancelling.wait(), 1)
        await asyncio.wait_for(restarted.wait(), 1)
        current = cog._transitions[m.id][1]
        release_old.set()
        await asyncio.gather(old, return_exceptions=True)
        assert not cog.service.due(cog.store.get(m.id), clock[0])
        assert len(cog.store.get(m.id).tiles) == 1
        clock[0] += 2
        release_new.set()
        await asyncio.wait_for(current, 1)
        saved = cog.store.get(m.id)
        assert saved.tiles[1].available_at == clock[0] and saved.ends_at == m.ends_at + 2
        assert saved.tiles[1].problem.url in text(board.view)
        assert sum('[Problem B]' in line for *_, line in cog.store.pending_feed()) == 1
        assert not cog._transitions and not cog.service.checking_breaks
