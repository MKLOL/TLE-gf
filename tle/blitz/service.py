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
        self.checking_breaks = {}

    def lock(self, guild_id, channel_id):
        return self._locks.setdefault((guild_id, channel_id), asyncio.Lock())

    @staticmethod
    def opening_board(match):
        """Only a missing countdown or first reveal can block the start of play."""
        context = match.context
        if not context.get('competition_id') or match.demo:
            return False
        if match.state == 'scheduled':
            return context.get('duel_countdown') == 'ready'
        return (match.state == 'active' and len(match.tiles) == 1 and not match.events
                and 'paused_at' not in context and not context.get('replaced')
                and not context.get('reroll') and bool(context.get('unpublished_problem')))

    @staticmethod
    def setup_failed(match, now):
        """Start the grace period on a real failure. Always try again before cancelling."""
        since = match.context.setdefault('setup_failed_since', now)
        if now - since < 10 * 60:
            return False
        # Settlement will release the competition and record an unrated receipt.
        match.state, match.finished_at, match.finish_reason = 'cancelled', now, 'setup-timeout'
        match.last_error = 'Setup failed for 10 minutes. Please try again.'
        match.reserve, match.tiles = [], []
        for key in ('setup_failed_since', 'duel_countdown', 'unpublished_problem'):
            match.context.pop(key, None)
        return True

    def opening_board_failed(self, match_id):
        # Publishing can move the deadline and remove the reveal marker before
        # a Discord edit raises. Only use the version actually committed.
        match = self.store.get(match_id)
        if not match or not self.opening_board(match):
            return
        first = 'setup_failed_since' not in match.context
        if self.setup_failed(match, time.time()) or first:
            self.store.save(match)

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
        match.context.pop('setup_failed_since', None)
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
        from tle.blitz.display import score_feed

        if match.context.get('reroll'):
            from tle.blitz.reroll import finish_reroll
            return await finish_reroll(self, match)
        observed_before = time.time()
        if (match.next_at is not None and match.next_at >= match.ends_at
                and observed_before >= match.ends_at):
            # The winning solve is final and the clock expired during its break.
            # No open problem remains for Codeforces to judge.
            blitz.complete(match, match.ends_at, 'time')
            self.store.save(match, feed=score_feed(match))
            return True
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
                    match.last_error = message
                    match.last_poll = time.time()
                    expired = (match.state == 'scheduled' and match.context.get('competition_id')
                               and self.setup_failed(match, match.last_poll))
                    if first_error or expired:
                        changed.append(match.id)
                    self.store.save(match, publish=first_error or expired)
            # Publish new problems immediately, before fetching the histories
            # of other matches. Final results wait for the Elo transaction.
            if updated and on_blitz_update and match.state in ('scheduled', 'active'):
                await on_blitz_update(match)
        return changed
