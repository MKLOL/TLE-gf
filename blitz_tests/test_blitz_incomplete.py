"""A partial Codeforces sweep cannot change who won a live Blitz problem."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from blitz_tests.test_blitz import game, pool, submit
from tle.blitz import engine, judge, reroll, timing
from tle.blitz.codeforces import CodeforcesClient
from tle.blitz.model import BlitzError, Match, new_match


@pytest.mark.asyncio
@pytest.mark.parametrize('missing', [
    {'author': None}, {'author': {}}, {'author': {'members': []}},
    {'author': {'members': [{}]}}, {'problem': None},
    {'problem': {'index': 'A', 'name': 'Mystery'}},
    {'problem': {'index': 'A', 'contestId': 99}}, {'verdict': []},
])
async def test_malformed_attempt_aborts_the_entire_sweep(missing):
    match = game()
    first = submit(match, 'Alice', 1001, 1)
    first.update(missing)
    api = CodeforcesClient()
    api.query = AsyncMock(return_value=[submit(match, 'Bob', 1002, 2), first])
    with pytest.raises(BlitzError, match='Retrying'):
        await api.history('Alice', since=1000)


@pytest.mark.asyncio
@pytest.mark.parametrize('since', [None, 1000])
async def test_unnamed_gym_problem_preserves_other_attempts_and_scores(since):
    match = game(ratings=[900])
    gym = submit(match, 'Bob', 1001, 1)
    gym['problem'] = dict(contestId=106606, index='1E', name='')
    solve = submit(match, 'Bob', 1002, 2)
    api = CodeforcesClient()
    api.query = AsyncMock(return_value=[solve, gym])
    history = await api.history('Bob', since=since)
    assert history == [solve, gym]
    if since is None:
        new = new_match(1, 2, 3, blitz=match.blitz)
        other = next(p for p in pool() if p.rating == 900 and p != match.tiles[0].problem)
        engine.prepare(new, [match.tiles[0].problem, other], history, 1010)
        assert judge.current(new).problem == other and not new.reserve
    else:
        engine.apply_submissions(match, history, 1010)
        assert match.winner == 'red' and match.events[0]['submission_id'] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize('problem', [
    dict(contestId=1234, index='A', name=''),
    dict(contestId=106606, index='', name=''),
    dict(contestId=106606, index='1E'),
    dict(contestId=106606, index='1E', name=None),
    dict(index='1E', name=''),
])
async def test_unnamed_gym_exception_requires_a_known_identity(problem):
    api = CodeforcesClient()
    api.query = AsyncMock(return_value=[dict(id=1, creationTimeSeconds=1001, problem=problem)])
    with pytest.raises(BlitzError, match='submission history'):
        await api.history('Alice')


@pytest.mark.asyncio
async def test_real_non_contest_problem_and_queued_verdict_are_valid():
    match = game()
    pending = submit(match, 'Alice', 1003, 1)
    del pending['verdict']
    other = submit(match, 'Alice', 1001, 2)
    other['problem'] = dict(problemsetName='acmsguru', index='101', name='Domino')
    api = CodeforcesClient()
    api.query = AsyncMock(return_value=[pending, other, dict(id=3, creationTimeSeconds=999)])
    assert await api.history('Alice', since=1000) == [pending, other]
    with pytest.raises(BlitzError, match='Retrying'):
        await api.history('Alice')


@pytest.mark.parametrize('verdict, winner', [('OK', 'blue'), ('WRONG_ANSWER', 'red')])
def test_partial_settlement_preserves_pending_and_later_across_restart(verdict, winner):
    match = game(ratings=[900], minutes=5)
    match.context['kind'] = 'challenge'
    first = submit(match, 'Alice', 1299, 1, 'TESTING')
    first['extra'] = 'unrelated submission data'
    later = submit(match, 'Bob', 1299, 2)
    engine.apply_submissions(match, [later, first], 1306)
    assert match.state == 'settling'
    assert 'unrelated submission data' not in json.dumps(match.context)
    for poll, rows in enumerate(([later], [], [first])):
        match = Match.from_dict(json.loads(json.dumps(match.to_dict())))
        engine.apply_submissions(match, rows, 1315 + poll * 5)
        assert match.state == 'settling' and not match.events
    first['verdict'] = verdict
    engine.apply_submissions(match, [first], 1330)
    assert match.state == 'finished' and match.winner == winner
    assert 'queued_attempts' not in match.context and 'pending_at' not in match.context


def test_new_earlier_ac_takes_precedence_over_missing_pending_row():
    match = game(ratings=[900])
    engine.apply_submissions(match, [submit(match, 'Alice', 1005, 2, 'TESTING')], 1010)
    engine.apply_submissions(match, [submit(match, 'Bob', 1005, 1)], 1015)
    assert match.winner == 'red' and 'queued_attempts' not in match.context


def test_grace_window_attempt_can_be_omitted_but_pause_still_applies():
    for pause in (False, True):
        match = game(ratings=[900])
        engine.apply_submissions(match, [submit(match, 'Alice', 1004, 1)], 1004.1)
        assert not match.events
        if pause:
            timing.pause(match, 1004.2)
            timing.resume(match, 1007)
        engine.apply_submissions(match, [submit(match, 'Bob', 1008, 2)], 1015)
        assert match.winner == ('red' if pause else 'blue')


def test_practice_skip_discards_queued_attempts():
    match = game(ratings=[900, 900])
    match.context['kind'] = 'practice'
    engine.apply_submissions(match, [submit(match, 'Alice', 1001, 1, 'TESTING')], 1010)
    judge.skip(match, match.host_id, 0, 1012)
    assert 'queued_attempts' not in match.context
    engine.apply_submissions(match, [submit(match, 'Alice', 1013, 2)], 1020)
    assert match.state == 'finished' and match.events[1]['submission_id'] == 2


@pytest.mark.asyncio
async def test_agreed_reroll_preserves_missing_pending_attempt(monkeypatch):
    match = game(ratings=[900])
    match.context['kind'] = 'challenge'
    tile = match.tiles[0]
    first = submit(match, 'Alice', 1001, 1, 'TESTING')
    engine.apply_submissions(match, [first], 1008)
    timing.pause(match, 1010)
    match.context['reroll'] = tile.problem.key
    monkeypatch.setattr('time.time', lambda: 1020)
    service = SimpleNamespace(submissions=AsyncMock(return_value=[]), store=Mock())
    assert await reroll.finish_reroll(service, match)
    assert not timing.paused(match) and match.tiles[0] is tile
    first['verdict'] = 'OK'
    engine.apply_submissions(match, [first], 1025)
    assert match.winner == 'blue'
