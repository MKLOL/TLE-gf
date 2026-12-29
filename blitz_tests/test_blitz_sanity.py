"""Check the standalone Blitz screens against the state behind their controls."""
import pytest

from blitz_tests import command_harness as harness
from blitz_tests.helpers import click
from blitz_tests.test_blitz import game, submit
from blitz_tests.test_standalone_blitz import OTHER, prepare, slash
from tle.blitz import display, engine, rules, timing
from tle.blitz.competition_views import ResignConfirm
from tle.blitz.model import BlitzError
from tle.blitz.simulation.panel import Input


@pytest.mark.asyncio
@pytest.mark.parametrize('division', [None, 'D2'])
async def test_reset_returns_to_opening_settings(monkeypatch, tmp_path, division):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        harness.message(bot, channel, ';blitz')
        saved = rules.options([900, 1700], [1, 5], pause=0, minutes=12)
        cog.store.save_setup_prefs(1, 3, {'blitz_custom': saved})
        panel = (await slash(bot, channel, 'duel', opponent=people[OTHER], custom=True, division=division))['view']
        expected = rules.options(rules.DIVISION_RATINGS['D2']) if division else saved
        assert panel.draft.options == expected
        await panel.choose(click(), 'preset', 'D3')
        panel.draft.options['duration_minutes'] = 55
        await panel.act(click(), 'reset')
        assert panel.draft.options == expected and not panel.draft.rated
        assert panel.draft.players['opponent'] == OTHER
        assert cog.store.setup_prefs(1, 3)['blitz_custom'] == saved


@pytest.mark.parametrize('pause,stamp', [(0, 1599), (60, 1300), (60, 1540), (60, 1570)])
def test_late_verdict_has_same_deadline_regardless_of_prior_polls(pause, stamp):
    pending, direct = [game(minutes=10, pause=pause) for _ in range(2)]
    for match in (pending, direct):
        match.context['kind'] = 'challenge'
    engine.apply_submissions(pending, [submit(pending, 'Alice', stamp, 1, 'TESTING')], 1605)
    assert pending.state == 'settling'
    for match in (pending, direct):
        engine.apply_submissions(match, [submit(match, 'Alice', stamp, 1)], 1615)
        assert match.state == 'active'
        assert match.ends_at - 1615 == 1600 - stamp
        assert timing.elapsed(match, match.starts_at, 1615) == stamp - match.starts_at
        if stamp + pause < 1600:
            if pause:
                assert match.next_at == 1615 + pause and len(match.tiles) == 1
                engine.apply_submissions(match, [], match.next_at)
            assert match.tiles[1].available_at == 1615 + pause
        else:
            assert match.next_at == 1615 + pause
            engine.apply_submissions(match, [], match.ends_at + 5)
            assert match.state == 'finished' and match.winner == 'blue'
            assert len(match.tiles) == 1 and match.finished_at == match.ends_at


@pytest.mark.parametrize('pause', [0, 60])
def test_fractional_reveal_preserves_last_eligible_second(pause):
    match = game(minutes=10, pause=pause, ratings=[900, 1100])
    match.context['kind'] = 'challenge'
    engine.apply_submissions(match, [submit(match, 'Alice', 1599 - pause, 1)], 1607.3)
    if pause:
        assert match.next_at == 1608 + pause
        engine.apply_submissions(match, [], match.next_at)
    opened = match.tiles[-1].available_at
    assert opened == 1608 + pause and match.ends_at == opened + 1
    assert timing.elapsed(match, match.starts_at, opened) == 599
    engine.apply_submissions(match, [submit(match, 'Alice', opened - 1, 2),
                                     submit(match, 'Bob', opened, 3)], opened + 7)
    assert match.state == 'finished' and match.winner == 'red'
    assert match.events[-1]['submission_id'] == 3


@pytest.mark.parametrize('pause_start', [1099, 1100, 1101, 1109, 1110, 1111, 1200])
def test_pause_near_overdue_break_has_same_cost_before_and_after_judging(pause_start):
    for judged in (True, False):
        match = game(minutes=10)
        match.context['kind'] = 'challenge'
        accepted = submit(match, 'Alice', 1040, 1)
        if judged:
            engine.apply_submissions(match, [accepted], 1050)
        timing.pause(match, pause_start)
        timing.resume(match, 1300)
        engine.apply_submissions(match, [accepted], 1310)
        expected = max(1310, 1300 + 1110 - pause_start) if judged else 1370
        if expected > 1310:
            assert match.next_at == expected
            engine.apply_submissions(match, [], expected)
        opened = match.tiles[-1].available_at
        assert opened == expected
        assert match.ends_at - opened == 500
        assert timing.elapsed(match, match.starts_at, opened) == 100


def test_rapid_pause_after_resume_cannot_credit_the_same_second_twice():
    match = game(minutes=10)
    timing.pause(match, 1010.5)
    timing.resume(match, 1020.5)
    timing.pause(match, 1020.8)
    timing.resume(match, 1030.1)
    assert match.ends_at == 1621
    assert timing.elapsed(match, match.starts_at, 1031) == 10


@pytest.mark.asyncio
async def test_overdue_break_during_retry_shows_remaining_time(monkeypatch):
    from blitz_tests.helpers import text
    from tle.blitz.board import BlitzBoard

    match = game(minutes=10)
    match.context['kind'] = 'challenge'
    engine.apply_submissions(match, [submit(match, 'Alice', 1120, 1)], 1125)
    match.last_error = 'Codeforces unavailable. Retrying shortly.'
    monkeypatch.setattr('time.time', lambda: 1650)
    content = text(BlitzBoard(None, match))
    assert 'Opening problem B' in content and 'Clock paused' in content
    assert '7:00 left' in content and 'Checking final submissions' not in content


def test_solve_list_distinguishes_paused_and_reroll():
    match = game()
    timing.pause(match, 1002)
    assert 'Paused' in display.details(match).fields[0].value
    match.context['reroll'] = match.tiles[0].problem.key
    assert 'Finding a replacement' in display.details(match).fields[0].value


def test_single_point_and_brackets_in_problem_title():
    match = game(ratings=[900], points=[1])
    match.tiles[0].problem.name = 'Sum of [l, r]'
    assert '1 problem in 40 min (1 pt)' in rules.summary(vars(match))
    assert r'Sum of \[l, r\]' in display.stage(match, active=True)
    engine.apply_submissions(match, [submit(match, 'Alice', 1010, 1)], 1015)
    assert '1 pt ' in display.details(match).fields[0].value
    assert '1 of 1 solved' in display.stage(match)
    assert 'All problems solved' not in display.stage(match)


@pytest.mark.asyncio
@pytest.mark.parametrize('solo', [True, False])
async def test_cancel_confirmation_does_not_end_match(solo):
    view = ResignConfirm(None, 'example', 3, solo=solo)
    with pytest.raises(BlitzError, match='another player'):
        await view.cancel.callback(click(OTHER))
    actor = click()
    await view.cancel.callback(actor)
    assert actor.response.edit_message.call_args.kwargs['view'] is None
    with pytest.raises(BlitzError, match='closed'):
        await view.resign.callback(actor)


@pytest.mark.asyncio
async def test_simulator_clock_only_offers_supported_shortcuts():
    assert 'sudden' not in Input(None, 'time', True).input.placeholder
