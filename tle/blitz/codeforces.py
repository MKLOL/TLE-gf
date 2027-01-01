"""Anonymous, paced Codeforces reads. No passwords or judge account writes."""
import asyncio
import time
from datetime import datetime, timezone

import aiohttp

from tle.util import codeforces_common
from tle.util.codeforces_api import GYM_ID_THRESHOLD

from .model import HANDLE_PATTERN, BlitzError, Problem

# Use the contest start, not its ID or a player's submission date.
CONTEST_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()

# Contests whose problems are not normal rated rounds, by name. The same list
# TLE's ;gitgud uses, so April Fools, Kotlin, marathon, and similar rounds never
# reach a board even though Codeforces gives their problems a rating.
NONSTANDARD_CONTEST_WORDS = ('wild', 'fools', 'unrated', 'surprise', 'unknown', 'friday', 'q#',
                             'testing', 'marathon', 'kotlin', 'onsite', 'experimental', 'abbyy', 'icpc')


def standard_contest(contest):
    start = contest.get('startTimeSeconds')
    if type(start) is not int or not 0 < start < CONTEST_CUTOFF:
        return False
    name = contest.get('name', '').lower()
    return contest.get('phase') == 'FINISHED' and not any(word in name for word in NONSTANDARD_CONTEST_WORDS)


def rated_pool(problems, contests):
    """Apply the same rating and contest filters to both sources."""
    started = {c['id']: c['startTimeSeconds'] for c in contests if standard_contest(c)}
    pool = [Problem.from_api(p) for p in problems
            if p.get('contestId') in started and p.get('rating')
            and p.get('type') == 'PROGRAMMING'
            and not any(tag.startswith('*') for tag in p.get('tags', []))]
    pool.sort(key=lambda p: started[p.contest_id])
    return pool


def cached_pool():
    # Running inside TLE, share its last successful problemset refresh. The
    # API fallback handles cold starts and expired caches.
    cache = codeforces_common.cache2
    if not cache or not cache.problem_cache.problems_last_cache:
        return []
    if time.time() - cache.problem_cache.problems_last_cache > 6 * 3600:
        return []
    return rated_pool((p._asdict() for p in cache.problem_cache.problems),
                      (c._asdict() for c in cache.contest_cache.contests))


def usable_submission(sub, *, scoring):
    """A missing problem or author must not silently discard a player's AC."""
    problem = sub.get('problem')
    if not isinstance(problem, dict):
        return False
    if not isinstance(problem.get('index'), str) or not problem['index']:
        return False
    contest_id = problem.get('contestId')
    # Non-contest problemsets such as acmsguru have no contestId.
    if type(contest_id) is not int and not problem.get('problemsetName'):
        return False
    # Some Gym submissions have an empty title. Keep their contest/index
    # identity, but require titles for matching duplicate regular-round tasks.
    gym = type(contest_id) is int and contest_id >= GYM_ID_THRESHOLD
    if not isinstance(problem.get('name'), str) or (not problem['name'] and not gym):
        return False
    if not scoring:
        return True  # Only the problem identity matters for the initial pool.
    author = sub.get('author')
    members = author.get('members') if isinstance(author, dict) else None
    if not isinstance(members, list) or not members:
        return False
    if not all(isinstance(m, dict) and isinstance(m.get('handle'), str) and m['handle']
               for m in members):
        return False
    # Codeforces may omit verdict while a submission is queued.
    verdict, tests = sub.get('verdict'), sub.get('passedTestCount')
    return ((verdict is None or isinstance(verdict, str) and bool(verdict))
            and (tests is None or type(tests) is int))


class CodeforcesClient:
    def __init__(self, *, session=None, pace=2.1):
        self.session = session
        self._own_session = session is None
        self._lock = asyncio.Lock()
        self._inflight = asyncio.Semaphore(3)
        self._pool_lock = asyncio.Lock()
        self._verified_aliases = {}
        self._next_request = 0.0
        self.pace = pace
        self._problems = None
        self._cache_time = 0

    async def close(self):
        if self.session and self._own_session:
            await self.session.close()

    async def query(self, method, **params):
        if self.session is None:
            self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=35))
        for attempt in range(3):
            try:
                # Space request starts even across games. A stalled response
                # need not hold the pacing lock during its entire timeout.
                async with self._inflight:
                    async with self._lock:
                        await asyncio.sleep(max(0, self._next_request - time.monotonic()))
                        self._next_request = time.monotonic() + self.pace
                    async with self.session.get('https://codeforces.com/api/' + method,
                                                params=dict(params, lang='en')) as response:
                        if response.status == 429 or response.status >= 500:
                            raise aiohttp.ClientError('Codeforces is temporarily busy')
                        if response.status not in (200, 400):
                            raise BlitzError('Codeforces is unavailable right now. Please try again later.')
                        data = await response.json()
                if not isinstance(data, dict) or 'status' not in data:
                    raise aiohttp.ClientError('Invalid Codeforces response')
                if data['status'] == 'OK' and data.get('result') is not None:
                    return data['result']
                comment = str(data.get('comment', ''))
                if 'limit' in comment.lower():
                    raise aiohttp.ClientError('Codeforces request limit')
                if 'not found' in comment.lower() or 'invalid handle' in comment.lower():
                    raise BlitzError('Codeforces could not find one of those handles. Check the spelling.')
                raise BlitzError('Codeforces could not complete that request. Please try again shortly.')
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                if isinstance(exc, BlitzError):
                    raise
                if attempt == 2:
                    raise BlitzError('Codeforces is not responding. Please retry shortly. Active matches will retry automatically.') from exc
                await asyncio.sleep(2 ** (attempt + 1))

    async def problems(self):
        async with self._pool_lock:
            if self._problems is not None and time.monotonic() - self._cache_time < 3600:
                return list(self._problems)
            pool = cached_pool()
            if not pool:
                result = await self.query('problemset.problems')
                contests = await self.query('contest.list', gym='false')
                pool = rated_pool(result['problems'], contests)
            if not pool:
                raise BlitzError('Codeforces returned an empty problem list. Retrying shortly.')
            self._problems, self._cache_time = pool, time.monotonic()
            return list(pool)

    async def _live_authors(self, handle, since, rows):
        """Magic may leave a former handle on solo submissions in user.status."""
        for i, row in enumerate(rows):
            author = row['author']
            members = author['members']
            if author.get('ghost') or len(members) != 1:
                continue
            name = members[0]['handle']
            if name.casefold() == handle.casefold():
                continue
            # Only verify against the account whose own history supplied the row.
            # Never accept an unrelated author based on that fact alone.
            key = (since, handle.casefold(), name.casefold())
            now = time.monotonic()
            if self._verified_aliases.get(key, 0) <= now:
                if not all(HANDLE_PATTERN.fullmatch(h) for h in (handle, name)):
                    raise BlitzError('Could not verify a submission author. Retrying shortly.')
                users = await self.query('user.info', handles=f'{handle};{name}')
                if (not isinstance(users, list) or len(users) != 2
                        or not all(isinstance(u, dict) and isinstance(u.get('handle'), str)
                                   and u['handle'].strip() for u in users)
                        or users[0]['handle'].casefold() != users[1]['handle'].casefold()
                        or users[0].get('registrationTimeSeconds') != users[1].get('registrationTimeSeconds')):
                    raise BlitzError('Could not verify a submission author. Retrying shortly.')
                if len(self._verified_aliases) >= 256:
                    self._verified_aliases.clear()
                self._verified_aliases[key] = now + 3600
            member = dict(members[0], handle=handle)
            rows[i] = dict(row, author=dict(author, members=[member]))
        return rows

    async def history(self, handle, since=None):
        """Page until the complete relevant time window has been read.

        Never use just the latest N submissions: long histories matter for
        eligibility, and a busy player must not lose a solve after an outage.
        """
        count = 10000 if since is None else 100
        offset = 1
        collected = {}
        while True:
            page = await self.query('user.status', handle=handle, **{'from': offset, 'count': count})
            if not isinstance(page, list):
                raise BlitzError('Could not verify the submission history. Retrying shortly.')
            for sub in page:
                if (not isinstance(sub, dict) or type(sub.get('id')) is not int
                        or type(sub.get('creationTimeSeconds')) is not int):
                    raise BlitzError('Could not verify the submission history. Retrying shortly.')
                if since is None or sub['creationTimeSeconds'] >= since:
                    if not usable_submission(sub, scoring=since is not None):
                        raise BlitzError('Could not verify the submission history. Retrying shortly.')
                    collected[sub['id']] = sub
            if (len(page) < count or
                    (since is not None and page[-1].get('creationTimeSeconds', 0) < since)):
                rows = list(collected.values())
                return rows if since is None else await self._live_authors(handle, since, rows)
            offset += count
