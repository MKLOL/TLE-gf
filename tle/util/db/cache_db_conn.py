import json
import sqlite3
import time
from collections import namedtuple
from pathlib import Path

from tle.util import codeforces_api as cf


class CacheQueryError(RuntimeError):
    """A bounded, read-only rating query could not be completed safely."""


_RATING_QUERY_MAX_ROWS = 2_000_000


def _namedtuple_factory(cursor, row):
    fields = [col[0] if col[0].isidentifier() else f'col_{i}'
              for i, col in enumerate(cursor.description)]
    Row = namedtuple("Row", fields)
    return Row(*row)


class CacheDbConn:
    def __init__(self, db_file):
        self.db_file = db_file
        self.conn = sqlite3.connect(db_file)
        self.create_tables()
        self._run_upgrades()

    def create_tables(self):
        # Table for contests from the contest.list endpoint.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS contest ('
            'id             INTEGER NOT NULL,'
            'name           TEXT,'
            'start_time     INTEGER,'
            'duration       INTEGER,'
            'type           TEXT,'
            'phase          TEXT,'
            'prepared_by    TEXT,'
            'PRIMARY KEY (id)'
            ')'
        )

        # Table for problems from the problemset.problems endpoint.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS problem ('
            'contest_id       INTEGER,'
            'problemset_name  TEXT,'
            '[index]          TEXT,'
            'name             TEXT NOT NULL,'
            'type             TEXT,'
            'points           REAL,'
            'rating           INTEGER,'
            'tags             TEXT,'
            'PRIMARY KEY (name)'
            ')'
        )

        # Table for rating changes fetched from contest.ratingChanges endpoint for every contest.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS rating_change ('
            'contest_id           INTEGER NOT NULL,'
            'handle               TEXT NOT NULL,'
            'rank                 INTEGER,'
            'rating_update_time   INTEGER,'
            'old_rating           INTEGER,'
            'new_rating           INTEGER,'
            'UNIQUE (contest_id, handle)'
            ')'
        )
        self.conn.execute('CREATE INDEX IF NOT EXISTS ix_rating_change_contest_id '
                          'ON rating_change (contest_id)')
        self.conn.execute('CREATE INDEX IF NOT EXISTS ix_rating_change_handle '
                          'ON rating_change (handle)')
        self.conn.execute('CREATE INDEX IF NOT EXISTS ix_rating_change_rating_update_time '
                          'ON rating_change (handle ASC, rating_update_time DESC)')

        # Table for problems fetched from contest.standings endpoint for every contest.
        # This is separate from table problem as it contains the same problem twice if it
        # appeared in both Div 1 and Div 2 of some round.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS problem2 ('
            'contest_id       INTEGER,'
            'problemset_name  TEXT,'
            '[index]          TEXT,'
            'name             TEXT NOT NULL,'
            'type             TEXT,'
            'points           REAL,'
            'rating           INTEGER,'
            'tags             TEXT,'
            'PRIMARY KEY (contest_id, [index])'
            ')'
        )
        self.conn.execute('CREATE INDEX IF NOT EXISTS ix_problem2_contest_id '
                          'ON problem2 (contest_id)')

        # Table for handle alias resolution (CF renames / new year magic).
        # Maps every known handle to its current canonical handle.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS handle_alias ('
            'handle          TEXT PRIMARY KEY,'
            'current_handle  TEXT NOT NULL,'
            'resolved_at     INTEGER NOT NULL'
            ')'
        )

    def _run_upgrades(self):
        from tle.util.db.cache_db_upgrades import registry
        # UpgradeRegistry expects namedtuple rows (result.version)
        old_factory = self.conn.row_factory
        self.conn.row_factory = _namedtuple_factory
        try:
            registry.ensure_version_table(self.conn)
            current = registry.get_current_version(self.conn)
            if current is None:
                # Check if handle_alias already exists (pre-upgrade DB)
                has_alias = self.conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='handle_alias'"
                ).fetchone()
                if has_alias:
                    registry.set_version(self.conn, '1.0.0')
                else:
                    registry.set_version(self.conn, registry.latest_version)
            registry.run(self.conn)
        finally:
            self.conn.row_factory = old_factory

    def cache_contests(self, contests):
        query = ('INSERT OR REPLACE INTO contest '
                 '(id, name, start_time, duration, type, phase, prepared_by) '
                 'VALUES (?, ?, ?, ?, ?, ?, ?)')
        rc = self.conn.executemany(query, contests).rowcount
        self.conn.commit()
        return rc

    def fetch_contests(self):
        query = ('SELECT id, name, start_time, duration, type, phase, prepared_by '
                 'FROM contest')
        res = self.conn.execute(query).fetchall()
        return [cf.Contest._make(contest) for contest in res]

    @staticmethod
    def _squish_tags(problem):
        return (problem.contestId, problem.problemsetName, problem.index, problem.name,
                problem.type, problem.points, problem.rating, json.dumps(problem.tags))

    def cache_problems(self, problems):
        query = ('INSERT OR REPLACE INTO problem '
                 '(contest_id, problemset_name, [index], name, type, points, rating, tags) '
                 'VALUES (?, ?, ?, ?, ?, ?, ?, ?)')
        rc = self.conn.executemany(query, list(map(self._squish_tags, problems))).rowcount
        self.conn.commit()
        return rc

    @staticmethod
    def _unsquish_tags(problem):
        args, tags = problem[:-1], json.loads(problem[-1])
        return cf.Problem(*args, tags)

    def fetch_problems(self):
        query = ('SELECT contest_id, problemset_name, [index], name, type, points, rating, tags '
                 'FROM problem')
        res = self.conn.execute(query).fetchall()
        return list(map(self._unsquish_tags, res))

    def save_rating_changes(self, changes, *, replace_contest_id=None):
        change_tuples = [(change.contestId,
                          change.handle,
                          change.rank,
                          change.ratingUpdateTimeSeconds,
                          change.oldRating,
                          change.newRating) for change in changes]
        query = ('INSERT OR REPLACE INTO rating_change '
                 '(contest_id, handle, rank, rating_update_time, old_rating, new_rating) '
                 'VALUES (?, ?, ?, ?, ?, ?)')
        with self.conn:
            if replace_contest_id is not None:
                self.conn.execute('DELETE FROM rating_change WHERE contest_id = ?',
                                  (replace_contest_id,))
            rc = self.conn.executemany(query, change_tuples).rowcount
        return rc

    def clear_rating_changes(self, contest_id=None):
        if contest_id is None:
            query = 'DELETE FROM rating_change'
            self.conn.execute(query)
        else:
            query = 'DELETE FROM rating_change WHERE contest_id = ?'
            self.conn.execute(query, (contest_id,))
        self.conn.commit()

    def get_users_with_more_than_n_contests(self, time_cutoff, n):
        return self._rating_handles(self.conn, time_cutoff, n)

    @staticmethod
    def _rating_handles(conn, time_cutoff, n):
        query = ('SELECT handle, COUNT(*) AS num_contests '
                 'FROM rating_change GROUP BY handle HAVING num_contests >= ? '
                 'AND MAX(rating_update_time) >= ?')
        result = []
        for row in conn.execute(query, (n, time_cutoff)):
            if len(result) >= _RATING_QUERY_MAX_ROWS:
                raise CacheQueryError('Too many rating records to process safely.')
            result.append(row[0])
        return result

    def read_rating_data(self, operation, *args, cancel_event, timeout=15):
        """Run in a worker using its own connection, never the live bot's DB.

        SQLite's progress handler interrupts actual work on timeout/cancellation;
        an asyncio timeout alone would leave the worker scanning in the background.
        """
        queries = {'handles': self._rating_handles,
                   'historical': self._historical_ratings}
        query = queries[operation]
        deadline = time.monotonic() + timeout
        uri = Path(self.db_file).resolve().as_uri() + '?mode=ro'
        conn = sqlite3.connect(uri, uri=True, timeout=min(timeout, 1))
        conn.set_progress_handler(
            lambda: cancel_event.is_set() or time.monotonic() >= deadline,
            10_000)
        try:
            if cancel_event.is_set() or time.monotonic() >= deadline:
                raise CacheQueryError('Rating query was cancelled or timed out.')
            return query(conn, *args)
        except sqlite3.OperationalError as error:
            if cancel_event.is_set() or time.monotonic() >= deadline:
                raise CacheQueryError(
                    'Rating query took too long; try a smaller selection.') from error
            raise CacheQueryError('Rating cache is busy; please try again later.') from error
        finally:
            conn.close()

    def get_all_rating_changes(self):
        query = ('SELECT contest_id, name, handle, rank, rating_update_time, old_rating, new_rating '
                 'FROM rating_change r '
                 'LEFT JOIN contest c '
                 'ON r.contest_id = c.id '
                 'ORDER BY rating_update_time')
        res = self.conn.execute(query)
        return (cf.RatingChange._make(change) for change in res)

    def get_handle_rating_mapping(self):
        """Returns a dict mapping each handle to their most recent new_rating.

        Uses a separate read-only connection so it can safely run in a background thread.
        Much faster than get_all_rating_changes() since it returns one row per handle
        (~900k rows) instead of all rating changes (~10M+ rows), and avoids the JOIN.
        """
        conn = sqlite3.connect(f'file:{self.db_file}?mode=ro', uri=True)
        try:
            query = ('SELECT handle, new_rating, MAX(rating_update_time) '
                     'FROM rating_change '
                     'GROUP BY handle')
            return {handle: new_rating for handle, new_rating, _ in conn.execute(query)}
        finally:
            conn.close()

    def get_rating_changes_for_contest(self, contest_id):
        query = ('SELECT contest_id, name, handle, rank, rating_update_time, old_rating, new_rating '
                 'FROM rating_change r '
                 'LEFT JOIN contest c '
                 'ON r.contest_id = c.id '
                 'WHERE r.contest_id = ?')
        res = self.conn.execute(query, (contest_id,)).fetchall()
        return [cf.RatingChange._make(change) for change in res]

    def has_rating_changes_saved(self, contest_id):
        query = ('SELECT contest_id '
                 'FROM rating_change '
                 'WHERE contest_id = ?')
        res = self.conn.execute(query, (contest_id,)).fetchone()
        return res is not None

    def get_rating_changes_for_handle(self, handle):
        query = ('SELECT contest_id, name, handle, rank, rating_update_time, old_rating, new_rating '
                 'FROM rating_change r '
                 'LEFT JOIN contest c '
                 'ON r.contest_id = c.id '
                 'WHERE r.handle = ?')
        res = self.conn.execute(query, (handle,)).fetchall()
        return [cf.RatingChange._make(change) for change in res]

    def get_all_ratings_before_timestamp(self, timestamp, handles=None):
        return self._historical_ratings(self.conn, timestamp, handles)

    @staticmethod
    def _historical_ratings(conn, timestamp, handles=None):
        prefix = ("SELECT contest_id, 'Dummy', handle, rank, rating_update_time, "
                  'old_rating, new_rating FROM rating_change '
                  'WHERE rating_update_time < ? ')
        suffix = 'GROUP BY handle HAVING MAX(rating_update_time)'
        if handles is None:
            batches = [None]
        else:
            handles = list(dict.fromkeys(handles))
            if len(handles) > _RATING_QUERY_MAX_ROWS:
                raise CacheQueryError('Too many rating records to process safely.')
            batches = [handles[start:start + 500]
                       for start in range(0, len(handles), 500)]
        result = []
        for batch in batches:
            clause = ('AND handle IN (' + ','.join('?' for _ in batch) + ') '
                      if batch is not None else '')
            params = (timestamp, *(batch or ()))
            for row in conn.execute(prefix + clause + suffix, params):
                if len(result) >= _RATING_QUERY_MAX_ROWS:
                    raise CacheQueryError('Too many rating records to process safely.')
                result.append(cf.RatingChange._make(row))
        return result

    def cache_problemset(self, problemset):
        query = ('INSERT OR REPLACE INTO problem2 '
                 '(contest_id, problemset_name, [index], name, type, points, rating, tags) '
                 'VALUES (?, ?, ?, ?, ?, ?, ?, ?)')
        rc = self.conn.executemany(query, list(map(self._squish_tags, problemset))).rowcount
        self.conn.commit()
        return rc

    def fetch_problems2(self):
        query = ('SELECT contest_id, problemset_name, [index], name, type, points, rating, tags '
                 'FROM problem2 ')
        res = self.conn.execute(query).fetchall()
        return list(map(self._unsquish_tags, res))

    def clear_problemset(self, contest_id=None):
        if contest_id is None:
            query = 'DELETE FROM problem2'
            self.conn.execute(query)
        else:
            query = 'DELETE FROM problem2 WHERE contest_id = ?'
            self.conn.execute(query, (contest_id,))

    def problemset_contest_ids(self):
        """Contest ids that have at least one problem stored in problem2."""
        return {row[0] for row in self.conn.execute(
            'SELECT DISTINCT contest_id FROM problem2').fetchall()}

    def fetch_problemset(self, contest_id):
        query = ('SELECT contest_id, problemset_name, [index], name, type, points, rating, tags '
                 'FROM problem2 '
                 'WHERE contest_id = ?')
        res = self.conn.execute(query, (contest_id,)).fetchall()
        return list(map(self._unsquish_tags, res))

    def problemset_empty(self):
        query = 'SELECT 1 FROM problem2'
        res = self.conn.execute(query).fetchone()
        return res is None

    def get_handle_aliases(self, handle):
        """Return all handles that map to the same current_handle as `handle`.
        Returns None if the handle has never been resolved."""
        # First find what current_handle this handle maps to
        row = self.conn.execute(
            'SELECT current_handle, resolved_at FROM handle_alias WHERE handle = ?',
            (handle,)
        ).fetchone()
        if row is None:
            return None, None
        current_handle, resolved_at = row
        # Find all handles (old and current) that map to the same current_handle
        rows = self.conn.execute(
            'SELECT handle FROM handle_alias WHERE current_handle = ?',
            (current_handle,)
        ).fetchall()
        return {r[0] for r in rows}, resolved_at

    def save_handle_aliases(self, alias_map, resolved_at):
        """Save handle alias mappings. alias_map is {handle: current_handle}."""
        query = ('INSERT OR REPLACE INTO handle_alias '
                 '(handle, current_handle, resolved_at) VALUES (?, ?, ?)')
        rows = [(h, cur, resolved_at) for h, cur in alias_map.items()]
        self.conn.executemany(query, rows)
        self.conn.commit()

    def close(self):
        self.conn.close()
