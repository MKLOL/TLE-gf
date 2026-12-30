"""A temporary CF rename can leave the old name in user.status."""
from unittest.mock import AsyncMock, call

import pytest

from blitz_tests.test_blitz import game, submit
from tle.blitz import engine
from tle.blitz.codeforces import CodeforcesClient
from tle.blitz.model import BlitzError
from tle.blitz.display import score_feed

pytestmark = pytest.mark.asyncio


async def test_magic_duel_replays_only_attempts_before_the_winning_ac():
    match = game()
    match.context['kind'] = 'challenge'
    match.feed_on = True
    # Three failed attempts, a win at 04:24, two more failed attempts after it.
    attempts = [submit(match, 'FormerName', 1000 + offset, i, 'WRONG_ANSWER')
                for i, offset in enumerate((137, 172, 239, 304, 319), 1)]
    ac = submit(match, 'Alice', 1264, 6)
    api = CodeforcesClient()
    user = dict(handle='Bob', registrationTimeSeconds=42)
    api.query = AsyncMock(side_effect=[attempts, [user, user], attempts, [ac]])
    first = await api.history('Bob', since=1000)
    second = await api.history('Bob', since=1000)
    assert first == second and attempts[0]['author']['members'][0]['handle'] == 'FormerName'
    assert api.query.await_args_list.count(call('user.info', handles='Bob;FormerName')) == 1
    verdicts = []
    combined = second + await api.history('Alice', since=1000)
    engine.apply_submissions(match, combined, 1325, blitz_verdicts=verdicts)
    assert match.tiles[0].blitz_wrong == {'red': 3}
    assert match.events[0]['team'] == 'blue'
    lines = score_feed(match, verdicts)
    assert [line.sid for line in lines] == [1, 2, 3, 6]
    assert all('FormerName' not in line.text for line in lines)


async def test_renamed_player_can_win_and_team_and_ghost_cannot():
    match = game()
    ghost = submit(match, 'Other', 1002, 1)
    ghost['author']['ghost'] = True
    team = submit(match, 'Other', 1003, 2)
    team['author']['members'].append(dict(handle='Bob'))
    early = submit(match, 'OldName', 1004, 3, 'TESTING')
    late = submit(match, 'Alice', 1005, 4)
    api = CodeforcesClient()
    user = dict(handle='Bob', registrationTimeSeconds=42)
    api.query = AsyncMock(side_effect=[[ghost, team, early], [user, user], [dict(early, verdict='OK')]])
    engine.apply_submissions(match, [late] + await api.history('Bob', since=1000), 1010)
    assert not match.events
    engine.apply_submissions(match, [late] + await api.history('Bob', since=1000), 1016)
    assert match.events[0]['submission_id'] == 3 and match.events[0]['team'] == 'red'
    assert api.query.await_count == 3


@pytest.mark.parametrize('users', [None, [], [dict(handle='Bob')], [{}, {}],
                                  [dict(handle='Bob'), dict(handle='Outsider')],
                                  [dict(handle='Bob', registrationTimeSeconds=i) for i in (1, 2)]])
async def test_cannot_verify_alias_retries_whole_sweep(users):
    row = submit(game(), 'Outsider', 1001, 1)
    api = CodeforcesClient()
    api.query = AsyncMock(side_effect=[[row], users])
    with pytest.raises(BlitzError, match='verify a submission author'):
        await api.history('Bob', since=1000)
    assert not api._verified_aliases


async def test_no_author_lookups_on_full_history_or_ordinary_live_polls():
    row = submit(game(), 'Other', 1001, 1)
    api = CodeforcesClient()
    api.query = AsyncMock(return_value=[row])
    assert await api.history('Bob') == [row]
    assert await api.history('OTHER', since=1000) == [row]
    assert api.query.await_count == 2
