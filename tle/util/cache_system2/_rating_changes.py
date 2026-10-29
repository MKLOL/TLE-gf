import asyncio
import logging
import threading
import time

from tle.util import codeforces_common as cf_common
from tle.util import codeforces_api as cf
from tle.util import events
from tle.util import tasks
from tle.util import paginator
from tle.util.db.cache_db_conn import CacheQueryError
from tle.util.cache_system2._common import (
    _CONTESTS_PER_BATCH_IN_CACHE_UPDATES, _is_blacklisted, late_rating_changes)


class RatingChangesCache:
    _RATED_DELAY = 36 * 60 * 60
    _RELOAD_DELAY = 10 * 60

    # A contest is re-fetched this many monitor ticks after its changes were
    # first saved. Codeforces can serve the list before it is complete, and
    # a member missing from that first copy was missing from the rank update
    # for good.
    _VERIFY_AFTER_TICKS = 1

    def __init__(self, cache_master):
        self.cache_master = cache_master
        self.monitored_contests = []
        self.handle_rating_cache = {}
        self.logger = logging.getLogger(self.__class__.__name__)
        self._to_verify = {}  # contest id -> (contest, ticks remaining)
        self._seen_recent_contests = set()
        self._query_future = None

    async def run(self):
        await self._refresh_handle_cache()
        if not self.handle_rating_cache:
            self.logger.warning('Rating changes cache on disk is empty. This must be populated '
                                'manually before use.')
        self._update_task.start()

    async def fetch_contest(self, contest_id):
        """Fetch rating changes for a particular contest. Intended for manual trigger."""
        contest = self.cache_master.contest_cache.contest_by_id[contest_id]
        changes = await self._fetch([contest])
        self.cache_master.conn.clear_rating_changes(contest_id=contest_id)
        await self._save_changes(changes)
        return len(changes)

    async def fetch_all_contests(self):
        """Fetch rating changes for all contests. Intended for manual trigger."""
        self.cache_master.conn.clear_rating_changes()
        return await self.fetch_missing_contests()

    async def fetch_missing_contests(self):
        """Fetch rating changes for contests which are not saved in database. Intended for
        manual trigger."""
        contests = self.cache_master.contest_cache.contests_by_phase['FINISHED']
        contests = [
            contest for contest in contests if not self.has_rating_changes_saved(contest.id)]
        total_changes = 0
        for contests_chunk in paginator.chunkify(contests, _CONTESTS_PER_BATCH_IN_CACHE_UPDATES):
            contests_chunk = await self._fetch(contests_chunk)
            await self._save_changes(contests_chunk)
            total_changes += len(contests_chunk)
        return total_changes

    def is_newly_finished_without_rating_changes(self, contest):
        now = time.time()
        return (contest.phase == 'FINISHED' and
                now - contest.end_time < self._RATED_DELAY and
                not self.has_rating_changes_saved(contest.id))

    @tasks.task_spec(name='RatingChangesCacheUpdate',
                     waiter=tasks.Waiter.for_event(events.ContestListRefresh))
    async def _update_task(self, _):
        # Some notes:
        # A hack phase is tagged as FINISHED with empty list of rating changes. After the hack
        # phase, the phase changes to systest then again FINISHED. Since we cannot differentiate
        # between the two FINISHED phases, we are forced to fetch during both.
        # A contest also has empty list if it is unrated. We assume that is the case if
        # _RATED_DELAY time has passed since the contest end.

        recent = [
            contest for contest in
            self.cache_master.contest_cache.contests_by_phase['FINISHED']
            if time.time() - contest.end_time < self._RATED_DELAY
               and not _is_blacklisted(contest)
        ]
        to_monitor = []
        for contest in recent:
            if not self.has_rating_changes_saved(contest.id):
                to_monitor.append(contest)
            elif contest.id not in self._seen_recent_contests:
                # A restart loses the in-memory verification queue. Recheck
                # recent saved contests once, including contests absent or
                # not yet FINISHED in the first disk snapshot we received.
                self._to_verify.setdefault(contest.id, (contest, self._VERIFY_AFTER_TICKS))
            self._seen_recent_contests.add(contest.id)

        # Refresh the work list without cancelling a fetch in flight. Once
        # changes are saved, verification is still work even though the
        # contest no longer belongs in to_monitor.
        self.monitored_contests = to_monitor
        if (to_monitor or self._to_verify) and not self._monitor_task.running:
            self._monitor_task.start()

    @tasks.task_spec(name='RatingChangesCacheUpdate.MonitorNewlyFinishedContests',
                     waiter=tasks.Waiter.fixed_delay(_RELOAD_DELAY))
    async def _monitor_task(self, _):
        self.monitored_contests = [
            contest for contest in self.monitored_contests
            if self.is_newly_finished_without_rating_changes(contest)
               and not _is_blacklisted(contest)
        ]

        await self._verify_saved()
        if not self.monitored_contests and not self._to_verify:
            self.logger.info('Rated changes fetched for contests that were being monitored.')
            await self._monitor_task.stop()
            return

        contest_changes_pairs = await self._fetch(self.monitored_contests)
        # Sort by the rating update time of the first change in the list of changes, assuming
        # every change in the list has the same time.
        contest_changes_pairs.sort(key=lambda pair: pair[1][0].ratingUpdateTimeSeconds)
        saved = self._store_changes(contest_changes_pairs)
        for contest, changes in contest_changes_pairs:
            self._to_verify[contest.id] = (contest, self._VERIFY_AFTER_TICKS)
            cf_common.event_sys.dispatch(events.RatingChangesUpdate, contest=contest,
                                         rating_changes=changes)
        if saved:
            await self._refresh_handle_cache()

    async def _verify_saved(self):
        """Re-fetch recently saved contests once; publish what the first copy missed.

        Late changes go out as their own RatingChangesUpdate, so the members
        left out of the original rank update get their own — and the mod log
        hears about it at WARNING, because it means the first fetch was short.
        """
        due = []
        for contest_id, (contest, ticks) in list(self._to_verify.items()):
            if ticks > 1:
                self._to_verify[contest_id] = (contest, ticks - 1)
            else:
                due.append(contest)
        for contest, fetched in await self._fetch(due):
            saved = self.cache_master.conn.get_rating_changes_for_contest(contest.id)
            new, changed = late_rating_changes(saved, fetched)
            if not new and not changed:
                # A prior save may have succeeded while refreshing the
                # in-memory ratings failed. Keep verification pending until
                # readers see the committed data, even with no new diff.
                await self._refresh_handle_cache()
                self._to_verify.pop(contest.id, None)
                self.logger.info('Verified rating changes for contest %s: complete', contest.id)
                continue
            # Keep members absent from a still-partial response, and replace
            # casing variants atomically instead of inserting duplicate rows.
            merged = {change.handle.lower(): change for change in saved}
            merged.update((change.handle.lower(), change) for change in fetched)
            self._store_changes([(contest, list(merged.values()))],
                                replace_contest_id=contest.id)
            self.logger.warning('Contest %s: first rating fetch was incomplete — %d missing, '
                                '%d recalculated; publishing the late changes',
                                contest.id, len(new), len(changed))
            cf_common.event_sys.dispatch(events.RatingChangesUpdate, contest=contest,
                                         rating_changes=new + changed)
            # Failed/empty fetches and cancellation leave the verification
            # queued for the next monitor tick.
            await self._refresh_handle_cache()
            self._to_verify.pop(contest.id, None)

    async def _fetch(self, contests):
        all_changes = []
        for contest in contests:
            try:
                changes = await cf.contest.ratingChanges(contest_id=contest.id)
                self.logger.info(f'{len(changes)} rating changes fetched for contest {contest.id}')
                if changes:
                    all_changes.append((contest, changes))
            except cf.CodeforcesApiError as er:
                self.logger.warning(f'Fetch rating changes failed for contest {contest.id}, ignoring. {er!r}')
                pass
        return all_changes

    def _store_changes(self, contest_changes_pairs, *, replace_contest_id=None):
        """Commit synchronously so callers can publish before their next await."""
        flattened = [change for _, changes in contest_changes_pairs for change in changes]
        if not flattened:
            return 0
        rc = self.cache_master.conn.save_rating_changes(
            flattened, replace_contest_id=replace_contest_id)
        self.logger.info(f'Saved {rc} changes to database.')
        return rc

    async def _save_changes(self, contest_changes_pairs):
        if self._store_changes(contest_changes_pairs):
            await self._refresh_handle_cache()

    async def _refresh_handle_cache(self):
        t0 = time.time()
        loop = asyncio.get_event_loop()
        handle_rating_cache = await loop.run_in_executor(
            None, self.cache_master.conn.get_handle_rating_mapping)
        self.handle_rating_cache = handle_rating_cache
        elapsed = time.time() - t0
        self.logger.info(f'Ratings for {len(handle_rating_cache)} handles cached in {elapsed:.2f}s')

    def get_users_with_more_than_n_contests(self, time_cutoff, n):
        return self.cache_master.conn.get_users_with_more_than_n_contests(time_cutoff, n)

    async def _read_rating_data(self, operation, *args):
        # Reject overlapping requests instead of accumulating executor jobs.
        # Shielding keeps the admission slot occupied until a cancelled
        # caller's SQLite worker has actually observed its cancellation signal.
        if self._query_future is not None:
            raise CacheQueryError('A rating query is already running; try again shortly.')
        cancelled = threading.Event()
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(
            None, lambda: self.cache_master.conn.read_rating_data(
                operation, *args, cancel_event=cancelled))
        self._query_future = future

        def finished(done):
            if self._query_future is done:
                self._query_future = None
            if not done.cancelled():
                done.exception()  # Consume failures when the caller was cancelled.

        future.add_done_callback(finished)
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async def fetch_users_with_more_than_n_contests(self, time_cutoff, n):
        return await self._read_rating_data('handles', time_cutoff, n)

    def get_rating_changes_for_contest(self, contest_id):
        return self.cache_master.conn.get_rating_changes_for_contest(contest_id)

    def has_rating_changes_saved(self, contest_id):
        return self.cache_master.conn.has_rating_changes_saved(contest_id)

    def get_rating_changes_for_handle(self, handle):
        return self.cache_master.conn.get_rating_changes_for_handle(handle)

    def get_current_rating(self, handle, default_if_absent=False):
        return self.handle_rating_cache.get(handle,
                                            cf.DEFAULT_RATING if default_if_absent else None)

    async def get_all_ratings_before_timestamp(self, timestamp, handles=None):
        res = await self._read_rating_data('historical', timestamp, handles)
        return {ratingchange.handle: ratingchange for ratingchange in res}

    def get_all_ratings(self):
        return list(self.handle_rating_cache.values())
