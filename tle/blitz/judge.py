"""The Blitz clock, single open problem, and first-accepted scoring."""
import math
from collections import Counter

from tle.blitz.engine import finish, newer_first, submission_key, submission_team
from tle.blitz.feed import TESTED
from tle.blitz.model import BlitzError, Tile

from . import timing
from .rules import LETTERS

# Compilation failures, infrastructure errors and skipped submissions are not judged attempts.
FAILED_ATTEMPTS = {*TESTED, 'PRESENTATION_ERROR', 'OUTPUT_LIMIT_EXCEEDED'}


class PoolEmpty(BlitzError):
    """Retrying the identical setup won't give both players a fresh problem."""


def prepare(match, eligible, now, rng):
    # Preflight the entire requested list before starting the clock. Do not put
    # unrevealed problems in tiles, which are accessible to shared board commands.
    need = Counter(match.blitz['ratings'])
    shown = set(match.context.get('prior_problems', ()))
    pool = [p for p in eligible if p.rating in need and p.name not in shown]
    available = Counter(p.rating for p in pool)
    for rating, count in need.items():
        if available[rating] < count:
            raise PoolEmpty(f'Need {count} fresh problem{"s" if count != 1 else ""} rated {rating}, found {available[rating]}. '
                            'Try a different Blitz lineup.')
    # Bound persisted games and poll writes even for very common ratings.
    match.reserve = []
    for rating, count in need.items():
        candidates = [p for p in pool if p.rating == rating]
        match.reserve.extend(newer_first(candidates, rng, limit=count + 16))
    if match.context.get('duel_countdown') == 'preparing':
        match.last_poll = match.last_error = None
        match.context['duel_countdown'] = 'ready'
        return
    start(match, now)


def start(match, now):
    match.context.pop('duel_countdown', None)
    match.starts_at = math.ceil(now)
    match.ends_at = match.starts_at + match.duration_minutes * 60
    match.state, match.last_error = 'active', None
    reveal(match, match.starts_at)


def reveal(match, at):
    rating = match.blitz['ratings'][len(match.events)]
    for index, problem in enumerate(match.reserve):
        if problem.rating == rating:
            match.tiles.append(Tile(match.reserve.pop(index), available_at=at, blitz_wrong={}))
            match.next_at = None
            return
    match.last_error = f'No fresh problem remains at {rating}.'
    match.state, match.finished_at, match.finish_reason = 'cancelled', at, 'problem-pool'
    match.reserve = []


def scores(match):
    totals = dict.fromkeys(match.teams, 0)
    for event in match.events:
        if event.get('action') != 'skip':
            totals[event['team']] += event['points']
    return totals


def complete(match, now, reason):
    totals = scores(match)
    winner = max(totals, key=totals.get) if len(set(totals.values())) > 1 else None
    finish(match, now, reason, winner)
    match.next_at = None


def current(match):
    if match.state == 'active' and len(match.tiles) > len(match.events):
        return match.tiles[-1]
    return None


def skip(match, user_id, index, now):
    if timing.delivering(match):
        raise BlitzError('Wait for the next board to appear.')
    if match.context.get('kind') != 'practice' or match.host_id != user_id:
        raise BlitzError('Only the player can skip a problem in solo practice.')
    tile = current(match)
    if not tile or index != len(match.events):
        raise BlitzError('That problem has already closed. Check the current board.')
    if now >= match.ends_at:
        raise BlitzError('Time is up. Waiting for the final verdicts.')
    match.context.pop('queued_attempts', None)
    match.events.append(dict(square=LETTERS[index], team=None, points=0, time=now,
                             problem=tile.problem.key, rating=tile.problem.rating, action='skip'))
    if len(match.events) == len(match.blitz['ratings']):
        complete(match, now, 'lineup-complete')
    elif math.ceil(now) >= match.ends_at:
        complete(match, match.ends_at, 'time')
    else:
        reveal(match, math.ceil(now))


def filter_reserve(match, submissions):
    """Drop attempted problems, including duplicate Div. 1/2 versions."""
    attempted = {submission_key(s) for s in submissions}
    names = {s.get('problem', {}).get('name') for s in submissions}
    match.reserve = [p for p in match.reserve if p.key not in attempted and p.name not in names]


def waiting(match):
    return (match.state in ('active', 'settling') and not match.demo
            and match.context.get('kind') in ('challenge', 'practice')
            and match.next_at is not None and match.next_at < match.ends_at
            and not timing.paused(match) and len(match.events) == len(match.tiles))


def open_after_break(match, now):
    """Only call with a complete preflight or full history for this break."""
    if not waiting(match) or now < match.next_at:
        return False
    # Use the same whole-second boundary for compensation and eligibility.
    # Rounding down here can consume the last playable second before reveal.
    start, end = match.next_at, math.ceil(now)
    if end > start:
        # A late AC can predate a moderator pause or a skip vote. That
        # interval has already been credited, so merge it into this hold.
        pauses = match.context.setdefault('pauses', [])
        match.ends_at += timing.elapsed(match, start, end)
        while pauses and pauses[-1][1] >= start:
            a, b = pauses.pop()
            start, end = min(start, a), max(end, b)
        pauses.append([start, end])
    # A pending verdict can move the match into settlement before the AC
    # arrives. Its submission time still decides whether play can resume.
    match.state, match.last_error = 'active', None
    reveal(match, end)
    return True


def ordered_attempts(match, tile, submissions, now):
    """Reconcile the current poll with submissions still awaiting judgment."""
    rows = {}
    queued = match.context.pop('queued_attempts', {})
    if queued.get('problem') == tile.problem.key:
        for sid, stamp, side, verdict, tests in queued['rows']:
            rows[sid] = side, dict(id=sid, creationTimeSeconds=stamp, verdict=verdict,
                                   passedTestCount=tests)
    for sub in submissions:
        if 'id' not in sub or submission_key(sub) != tile.problem.key:
            continue
        if len(sub.get('author', {}).get('members', [])) != 1:
            continue
        if side := submission_team(match, sub):
            rows[sub['id']] = side, sub
    # A pause may since have invalidated an attempt in the grace window.
    eligible = []
    for side, row in rows.values():
        stamp = row.get('creationTimeSeconds', 0)
        if tile.available_at <= stamp < match.ends_at and stamp <= now and not timing.excluded(match, stamp):
            eligible.append((side, row))
    return sorted(eligible, key=lambda row: (row[1]['creationTimeSeconds'], row[1]['id']))


def apply(match, submissions, now, grace, observed_before, *, verdicts=None):
    if timing.paused(match) or timing.delivering(match):
        return False
    before = (len(match.events), len(match.tiles), match.state, match.last_error)
    horizon = min(now, observed_before) if observed_before is not None else now
    cutoff = horizon - grace
    # Start the five-second interval when the sweep begins so a slow API
    # response needn't postpone the next check by a full extra cycle.
    match.last_poll, match.last_error = horizon, None
    filter_reserve(match, submissions)
    pending = False
    match.context.pop('pending_at', None)
    attempts_changed = False
    if len(match.tiles) > len(match.events):
        tile = match.tiles[-1]
        # Live polls supply the full history. The private simulator only sends
        # newly judged moves. Build a new counter so Undo keeps the old tile.
        wrong = Counter(tile.blitz_wrong) if match.demo else Counter()
        attempts = ordered_attempts(match, tile, submissions, now)
        for pos, (side, s) in enumerate(attempts):
            stamp = s['creationTimeSeconds']
            if stamp > cutoff or s.get('verdict') in (None, 'TESTING'):
                pending = True
                if not match.demo:
                    # A partial poll must not erase an earlier pending verdict
                    # or a later AC waiting behind it. Persist only scoring data.
                    match.context['queued_attempts'] = dict(problem=tile.problem.key, rows=[
                        [row['id'], row['creationTimeSeconds'], owner, row.get('verdict'), row.get('passedTestCount')]
                        for owner, row in attempts[pos:]])
                if match.context.get('kind') == 'challenge':
                    match.context['pending_at'] = stamp
                break  # A later, faster verdict cannot steal this problem.
            if s['verdict'] != 'OK':
                if s['verdict'] in FAILED_ATTEMPTS:
                    wrong[side] += 1
                # Only report submissions the judge reached, never a future
                # problem, a queued verdict, or an attempt after the first AC.
                if verdicts is not None:
                    verdicts.append((len(match.events), side, s))
                continue
            index = len(match.events)
            tile.owner, tile.locked = side, True
            match.events.append(dict(square=LETTERS[index], team=side, points=match.blitz['points'][index],
                                     time=stamp, problem=tile.problem.key, rating=tile.problem.rating,
                                     submission_id=s['id'], action='score'))
            if match.context.get('pauses'):
                match.events[-1]['solve_seconds'] = timing.elapsed(match, tile.available_at, stamp)
            if len(match.events) == len(match.blitz['ratings']):
                reason = 'lineup-complete' if any(e.get('action') == 'skip' for e in match.events) else 'all-solved'
                complete(match, stamp, reason)
            else:
                # Poll latency counts toward the break. Never accept a solve on
                # the next problem before it has actually been revealed.
                match.next_at = timing.break_until(match, stamp)
            break
        attempts_changed = wrong != tile.blitz_wrong
        tile.blitz_wrong = dict(wrong)
    if match.state != 'finished':
        # An outage may hide the winning submission until after the whole
        # break, even past the original deadline. Restore that lost interval
        # just as we would if the win had been saved before the outage.
        if open_after_break(match, now):
            return True
        if now >= match.ends_at:
            if pending or cutoff < match.ends_at:
                match.state = 'settling'
            else:
                complete(match, match.ends_at, 'time')
        elif match.next_at is not None and match.next_at <= now and math.ceil(now) < match.ends_at:
            reveal(match, math.ceil(now))
    return attempts_changed or before != (len(match.events), len(match.tiles), match.state, match.last_error)


def due(match, now):
    if timing.delivering(match):
        return False
    if timing.paused(match) and match.context.get('reroll'):
        # Allow the normal three-second verdict grace window to close before
        # querying both players for submissions made before they agreed.
        return now >= match.context['paused_at'] + 3
    if timing.paused(match):
        return False
    if match.last_error:
        return now - (match.last_poll or 0) >= 10
    if match.next_at is not None and now < match.ends_at:
        return now >= match.next_at
    return not match.last_poll or now - match.last_poll >= 5
