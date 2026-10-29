"""Problem-rating fallback reads only the participants it needs, once."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tle.cogs._contests_problemratings import ProblemRatingsMixin
from tle.cogs._contests_helpers import ContestCogError
from tle.util import codeforces_api as cf
from tle.util import codeforces_common as cf_common
from tle.util.db.cache_db_conn import CacheQueryError


@pytest.fixture
def computation(monkeypatch):
    contests = [SimpleNamespace(id=i, startTimeSeconds=1000, name=f'Round {i}')
                for i in (1, 2)]
    problems = [SimpleNamespace(name='Problem', index='A', rating=None)]

    def participant(handle):
        return SimpleNamespace(
            party=SimpleNamespace(members=[SimpleNamespace(handle=handle)]),
            problemResults=[SimpleNamespace(points=1)])

    api = SimpleNamespace(
        list=AsyncMock(return_value=contests),
        standings=AsyncMock(side_effect=[
            (None, problems, [participant('alice')]),
            (None, problems, [participant('bob')])]),
        ratingChanges=AsyncMock(return_value=[]))
    monkeypatch.setattr(cf, 'contest', api, raising=False)
    monkeypatch.setattr(cf, 'CONTEST_BASE_URL', 'https://codeforces.com/contest/', raising=False)
    historical = AsyncMock(return_value={
        name: SimpleNamespace(newRating=1500) for name in ('alice', 'bob')})
    monkeypatch.setattr(cf_common, 'cache2', SimpleNamespace(
        rating_changes_cache=SimpleNamespace(
            get_all_ratings_before_timestamp=historical)), raising=False)
    return SimpleNamespace(ctx=SimpleNamespace(send=AsyncMock()),
                           historical=historical, api=api)


def test_combined_contests_share_one_participant_scoped_lookup(computation):
    result = asyncio.run(ProblemRatingsMixin()._compute_problem_ratings(
        computation.ctx, 1))
    computation.historical.assert_awaited_once_with(1000, handles={'alice', 'bob'})
    assert result[0] == 'Round 1'
    assert result[2] == ['A']
    assert result[-1] is True


def test_rated_contest_participants_do_not_need_historical_lookup(computation):
    computation.api.ratingChanges.side_effect = [[], [
        SimpleNamespace(handle='bob', oldRating=1600)]]
    asyncio.run(ProblemRatingsMixin()._compute_problem_ratings(computation.ctx, 1))
    computation.historical.assert_awaited_once_with(1000, handles={'alice'})


def test_query_budget_failure_is_a_readable_command_error(computation):
    computation.historical.side_effect = CacheQueryError('Rating cache is busy')
    with pytest.raises(ContestCogError, match='Rating cache is busy'):
        asyncio.run(ProblemRatingsMixin()._compute_problem_ratings(computation.ctx, 1))
