"""Replace a duel or solo practice problem without advancing the Blitz lineup."""
import asyncio
import random
import time

from tle.blitz.engine import newer_first, submission_key
from tle.blitz.model import BlitzError, Tile

from . import display, judge, rules, timing


def spare(match, attempts):
    index = len(match.events)
    rating = match.tiles[index].problem.rating
    needed = match.blitz['ratings'][index + 1:].count(rating)
    keys = {submission_key(s) for s in attempts}
    names = {s.get('problem', {}).get('name') for s in attempts}
    choices = [p for p in match.reserve if p.rating == rating and p.key not in keys and p.name not in names]
    # Don't consume the only remaining candidate for another slot of this rating.
    return choices[0] if len(choices) > needed else None


async def refill(api, match):
    """Only needed after exhausting the extra draws prepared at the start."""
    rating = judge.current(match).problem.rating
    known = [t.problem for t in match.tiles] + match.reserve
    keys = {p.key for p in known}
    names = {p.name for p in known} | set(match.context.get('replaced', ()))
    for handle in match.handles:
        for attempt in await api.history(handle):
            keys.add(submission_key(attempt))
            names.add(attempt.get('problem', {}).get('name'))
    pool = []
    for p in await api.problems():
        if p.rating == rating and p.key not in keys and p.name not in names:
            keys.add(p.key)
            names.add(p.name)
            pool.append(p)
    match.reserve.extend(newer_first(pool, random.SystemRandom(), limit=16))


async def candidates(service, match):
    submissions = await service.submissions(match)
    if not spare(match, submissions):
        await refill(service.api, match)
    return submissions


async def finish_reroll(service, match):
    # The vote and pause were saved together. On restart the ordinary judge
    # resumes here. Never replace a problem on a partial or pending verdict.
    if not judge.due(match, time.time()):
        return False
    key = match.context.pop('reroll')
    tile = judge.current(match)
    index = len(match.events)
    letter = rules.LETTERS[index]
    lines = []
    try:
        submissions = await asyncio.wait_for(candidates(service, match), timeout=30)
    except (BlitzError, asyncio.TimeoutError, OSError):
        timing.resume(match, time.time())
        lines.append(f'Couldn’t check Codeforces. Keep playing **{letter}**.')
    else:
        now = time.time()
        opened = timing.resume(match, now)
        verdicts = []
        judge.apply(match, submissions, now, 0, now, verdicts=verdicts)
        # Collect failed attempts against their original problem before swapping.
        lines.extend(display.score_feed(match, verdicts))
        if judge.current(match) is not tile or tile.problem.key != key:
            lines.append(f'**{letter}** closed before the reroll. The result stands.')
        elif match.context.get('queued_attempts'):
            lines.append(f'**{letter}** has a pending submission. Keep playing until it’s judged.')
        elif problem := spare(match, submissions):
            match.reserve.remove(problem)
            match.context.setdefault('replaced', []).append(tile.problem.name)
            # Only a successful replacement refunds play. The search and any
            # earlier pauses in this slot have already been credited.
            timing.credit_wait(match, tile.available_at, opened)
            match.tiles[index] = Tile(problem, available_at=opened, blitz_wrong={})
            lines.append(f'New **[{letter}](<{problem.url}>)** · {problem.rating} rating. '
                         f'Clock reset to the start of {letter}.')
        else:
            lines.append(f'No other fresh problem at this rating. Keep playing **{letter}**.')
    service.store.save(match, feed=lines)
    return True
