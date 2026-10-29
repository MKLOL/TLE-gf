"""Bounded, cooperative implementation of contest problem-rating estimates."""
import asyncio

from tle.util.plot_safety import PlotSafetyError


MAX_ESTIMATE_OPERATIONS = 20_000_000
MAX_ESTIMATE_CONTESTANTS = 100_000
MAX_ESTIMATE_PROBLEMS = 100
_PROBABILITY_PASSES = 13  # 4096, 2048, ..., 1, preserving the original search.
_YIELD_EVERY = 512


def validate_estimate_work(problem_names, ranklists):
    """Reject oversized work before building per-problem inputs or querying ratings."""
    contestants = sum(len(rows) for rows in ranklists)
    operations = len(problem_names) * contestants * (_PROBABILITY_PASSES + 1)
    if (len(problem_names) > MAX_ESTIMATE_PROBLEMS
            or contestants > MAX_ESTIMATE_CONTESTANTS
            or operations > MAX_ESTIMATE_OPERATIONS):
        raise PlotSafetyError('Contest is too large to estimate problem ratings safely.')


async def estimate_difficulty(ratings, solved):
    """Keep the historical numeric calculation, yielding between bounded chunks."""
    ans = -1000
    jump = 4096
    while jump >= 1:
        dif = ans + jump
        prob = 1
        d = 0
        for index, (rating, success) in enumerate(zip(ratings, solved), start=1):
            p = 1 / (1 + 10**((dif - rating) / 400))
            d += p
            if success:
                d -= 1
            prob *= p if success else (1 - p)
            if index % _YIELD_EVERY == 0:
                await asyncio.sleep(0)
        if d > 0 and prob < .95:
            ans += jump
        jump /= 2
        await asyncio.sleep(0)
    return round(ans + 1)


async def estimate_problem_ratings(problem_names, problems, ranklists, rating_cache):
    validate_estimate_work(problem_names, ranklists)
    # A repeated name used the last matching index in the old implementation.
    indices = [{problem.name: index for index, problem in enumerate(contest)}
               for contest in problems]
    predicted = []
    for name in problem_names:
        ratings, solves = [], []
        scanned = 0
        for index_by_name, rows in zip(indices, ranklists):
            index = index_by_name.get(name)
            if index is None:
                continue
            for row in rows:
                handle = row.party.members[0].handle
                if handle in rating_cache:
                    solves.append(min(row.problemResults[index].points, 1))
                    ratings.append(rating_cache[handle])
                scanned += 1
                if scanned % _YIELD_EVERY == 0:
                    await asyncio.sleep(0)
        predicted.append(await estimate_difficulty(ratings, solves))
    return predicted
