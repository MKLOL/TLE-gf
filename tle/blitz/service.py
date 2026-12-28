"""Coordinate paced Codeforces reads and durable match updates."""
import asyncio
import time

from tle.blitz import judge as blitz

from . import engine
from .accounts import Accounts
from .model import BlitzError
from .store import StateConflict


class Service:
    def __init__(self, store, api):
        self.store, self.api = store, api
        self.accounts = Accounts()
        self._locks = {}
        self.checking_breaks = set()

    def lock(self, guild_id, channel_id):
        return self._locks.setdefault((guild_id, channel_id), asyncio.Lock())

    async def begin(self, match):
        problems = await self.api.problems()
        attempts = []
        for handle in match.handles:
            attempts.extend(await self.api.history(handle))
        try:
            engine.prepare(match, problems, attempts, time.time())
        except blitz.PoolEmpty as error:
            match.state, match.last_error = 'cancelled', str(error)
            match.finished_at, match.finish_reason = time.time(), 'problem-pool'
        self.store.save(match)

    def start_prepared(self, match, now):
        # Both the timer and the periodic judge take the match lock and
        # reload the saved state before attempting to open problem A.
        if (match.state != 'scheduled' or match.context.get('duel_countdown') != 'sent'
                or now < match.scheduled_at):
            return False
        blitz.start(match, now)
        self.store.save(match)
        return True

    async def submissions(self, match):
        submissions = []
        # A partial field cannot decide the winner.
        for handle in match.handles:
            submissions.extend(await self.api.history(handle, since=match.starts_at))
        return submissions

    async def poll(self, match):
        if match.context.get('reroll'):
            from tle.blitz.reroll import finish_reroll
            return await finish_reroll(self, match)
        observed_before = time.time()
        submissions = await self.submissions(match)
        now = time.time()
        if blitz.waiting(match) and now >= match.next_at:
            # The timer may have been interrupted by a restart. A break has
            # no open problem to judge, only the remaining pool to filter.
            blitz.filter_reserve(match, submissions)
            if blitz.open_after_break(match, now):
                match.last_poll = observed_before
                self.store.save(match)
                return True
        blitz_verdicts = []
        changed = engine.apply_submissions(match, submissions, now,
                                           observed_before=observed_before, blitz_verdicts=blitz_verdicts)
        from tle.blitz.display import score_feed
        self.store.save(match, publish=changed, feed=score_feed(match, blitz_verdicts))
        return changed

    def due(self, match, now):
        if not match or match.demo or match.state not in ('scheduled', 'active', 'settling'):
            return False
        if match.state == 'scheduled':
            if match.scheduled_at > now or match.context.get('duel_countdown') == 'ready':
                return False  # A scheduled countdown must reach Discord first.
        else:
            return match.id not in self.checking_breaks and blitz.due(match, now)
        return not match.last_poll or now - match.last_poll >= 10

    async def tick(self, *, on_blitz_update=None, games=None):
        changed = []
        for saved in self.store.live() if games is None else games:
            lock = self.lock(saved.guild_id, saved.channel_id)
            if lock.locked() or saved.demo:
                continue
            async with lock:
                match = self.store.get(saved.id)
                now = time.time()
                if not self.due(match, now):
                    continue
                updated = False
                try:
                    if match.state == 'scheduled':
                        if not self.start_prepared(match, now):
                            await self.begin(match)
                        updated = True
                        changed.append(match.id)
                    elif match.state in ('active', 'settling'):
                        updated = await self.poll(match)
                        changed.append(match.id)
                except StateConflict:
                    # Another writer changed this match mid-poll; its saved state wins.
                    # Saving our stale copy would raise again and skip every later match.
                    continue
                except (BlitzError, asyncio.TimeoutError, OSError) as exc:
                    message = str(exc) if isinstance(exc, BlitzError) else 'Codeforces unavailable. Retrying shortly.'
                    first_error = match.last_error != message
                    if first_error:
                        changed.append(match.id)
                    match.last_error = message
                    match.last_poll = time.time()
                    self.store.save(match, publish=first_error)
            # Publish new problems immediately, before fetching the histories
            # of other matches. Final results wait for the Elo transaction.
            if updated and on_blitz_update and match.state in ('scheduled', 'active'):
                await on_blitz_update(match)
        return changed
