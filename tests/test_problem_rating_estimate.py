"""Problem estimates preserve results while bounding work and yielding to Discord."""
import asyncio
from types import SimpleNamespace

import pytest

from tle.cogs import _problem_rating_estimate as estimate
from tle.util.plot_safety import PlotSafetyError


# Outputs captured from the existing estimator before making it cooperative.
@pytest.mark.parametrize('ratings,solves,expected', [
    ([], [], -999),
    ([1500], [1], -999),
    ([1500], [0], 2012),
    ([0, 800, 1200, 1600, 2000, 2400], [0, 0, 0, 1, 1, 1], 1399),
    ([1200, 1400, 1600, 1800, 2000], [1, 0, 1, 0, 1], 1488),
    ([1000, 1400, 1800, 2200], [0, .5, 1, 0], 1600),
    ([1700] * 8, [1, 1, 1, 1, 0, 0, 0, 0], 1700),
])
def test_cooperative_estimator_preserves_existing_numeric_results(ratings, solves, expected):
    assert asyncio.run(estimate.estimate_difficulty(ratings, solves)) == expected


def row(handle, points):
    return SimpleNamespace(
        party=SimpleNamespace(members=[SimpleNamespace(handle=handle)]),
        problemResults=[SimpleNamespace(points=point) for point in points])


def test_combined_problem_lookup_preserves_last_matching_index_and_skips_unknown_users():
    problem = lambda name: SimpleNamespace(name=name)
    problems = [[problem('P'), problem('P')], [problem('Q'), problem('P')]]
    ranklists = [[row('alice', [0, 1])] * 4,
                 [row('alice', [1, 0])] * 4 + [row('unknown', [0, 1])]]
    result = asyncio.run(estimate.estimate_problem_ratings(
        ['P'], problems, ranklists, {'alice': 1700}))
    assert result == [1700]


def test_estimation_allows_heartbeat_to_run_during_probability_and_input_passes():
    problems = [[SimpleNamespace(name='P')]]
    ranklists = [[row('alice', [1])] * 4096]

    async def run():
        calculation = asyncio.create_task(estimate.estimate_problem_ratings(
            ['P'], problems, ranklists, {'alice': 1500}))
        beats = 0
        while not calculation.done():
            await asyncio.sleep(0)
            beats += 1
        assert await calculation == [-999]
        assert beats > 50

    asyncio.run(run())


@pytest.mark.parametrize('problem_count,contestant_count', [
    (101, 1),                 # Too many problems, even with little probability work.
    (1, 100001),              # Too much retained participant data.
    (15, 100000),             # 21M input/probability operations.
])
def test_oversized_work_is_rejected_before_reading_rows(problem_count, contestant_count):
    class UnreadRows:
        def __len__(self):
            return contestant_count

        def __iter__(self):
            raise AssertionError('Oversized data must not be traversed')

    with pytest.raises(PlotSafetyError, match='too large'):
        asyncio.run(estimate.estimate_problem_ratings(
            ['P'] * problem_count, [], [UnreadRows()], {}))
