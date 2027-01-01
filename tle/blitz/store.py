"""Private SQLite persistence with optimistic writes and one live match/channel."""
import json
import sqlite3
from pathlib import Path

from tle.util import file_permissions

from .competition_store import CompetitionStore
from .feed import CANCELLED, duel_users, opening_line
from .model import BlitzError, Match
from .progress import ProgressStore


class StateConflict(BlitzError):
    pass


class BlitzStore(CompetitionStore, ProgressStore):
    # Headless judges have no Discord messages to acknowledge. The live cog
    # turns this on when it attaches the publisher.
    track_reveals = False

    def __init__(self, path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with file_permissions.private_umask():
            file_permissions.prepare_sqlite_database(path)
            self.connection = sqlite3.connect(str(path))
            try:
                self._initialize()
            except Exception:
                self.connection.close()
                raise
            finally:
                file_permissions.harden_sqlite_files(path)

    def _initialize(self):
        self.connection.execute('PRAGMA journal_mode=WAL')
        self.connection.execute('PRAGMA busy_timeout=5000')
        self.connection.executescript('''
            CREATE TABLE IF NOT EXISTS blitz_matches (
                id TEXT PRIMARY KEY, guild_id INTEGER NOT NULL,
                channel_id INTEGER NOT NULL, state TEXT NOT NULL,
                created_at REAL NOT NULL, revision INTEGER NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS blitz_live_channel
                ON blitz_matches(guild_id, channel_id)
                WHERE state IN ('scheduled','active','settling');
            CREATE INDEX IF NOT EXISTS blitz_channel_history
                ON blitz_matches(guild_id, channel_id, created_at DESC);
            CREATE TABLE IF NOT EXISTS blitz_board_outbox (
                match_id TEXT PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS blitz_feed_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT, match_id TEXT NOT NULL,
                channel_id INTEGER NOT NULL, text TEXT NOT NULL
            );
        ''')
        self._init_competitions()
        self._init_progress()
        self.connection.execute('''CREATE TABLE IF NOT EXISTS blitz_setup_prefs (
            guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL, payload TEXT NOT NULL,
            PRIMARY KEY (guild_id, user_id))''')

    def close(self):
        self.connection.close()

    def create(self, match):
        try:
            with self.connection:
                self.connection.execute(
                    'INSERT INTO blitz_matches VALUES (?,?,?,?,?,?,?)',
                    (match.id, match.guild_id, match.channel_id, match.state,
                     match.created_at, match.revision, json.dumps(match.to_dict())))
                self._queue_board(match.id)
        except sqlite3.IntegrityError as exc:
            raise BlitzError('This channel already has a live match. Check the current board.') from exc

    def save(self, match, *, publish=True, feed=()):
        """Feed lines commit with the match, so a conflict or crash never posts twice or loses one."""
        # Setup failures and exhausted problem pools can bypass the scoring poll.
        if (publish and match.state == 'cancelled' and not match.feed_result
                and match.feed_on and duel_users(match)):
            feed = (*feed, CANCELLED)
            match.feed_result = True
        if (self.track_reveals and publish and match.state == 'active'
                and len(match.tiles) > len(match.events)):
            previous = self.connection.execute(
                "SELECT json_extract(payload, '$.tiles[#-1].problem'), json_array_length(payload, '$.tiles') "
                "FROM blitz_matches WHERE id=?",
                (match.id,)).fetchone()
            if not previous or not previous[0] or json.loads(previous[0]) != vars(match.tiles[-1].problem):
                # The new tile and the retryable board edit commit together.
                match.context['unpublished_problem'] = match.tiles[-1].problem.key
                # Append after the AC, including zero-length breaks. Replacing a
                # tile in place already has its own reroll announcement.
                if previous and previous[1] < len(match.tiles) and (line := opening_line(match)):
                    feed = (*feed, line)
        with self.connection:
            revision = self._write_match(match, publish=publish)
            self._queue_lines(match, feed)
        match.revision = revision

    def pending_feed(self, limit=50, *, after=0):
        return self.connection.execute(
            'SELECT id, match_id, channel_id, text FROM blitz_feed_outbox '
            'WHERE id>? ORDER BY id LIMIT ?', (after, limit)).fetchall()

    def feed_window(self):
        """Page past blocked threads without holding a DB cursor during Discord I/O."""
        last, = self.connection.execute('SELECT MAX(id) FROM blitz_feed_outbox').fetchone()
        after = 0
        while last and after < last:
            rows = self.pending_feed(after=after)
            if not rows:
                return
            for row in rows:
                if row[0] > last:
                    return  # New arrivals belong to the next pass.
                # A concurrent poll can supersede a progress row during a send.
                if self.connection.execute('SELECT 1 FROM blitz_feed_outbox WHERE id=?', (row[0],)).fetchone():
                    yield row
            after = rows[-1][0]

    def ack_feed(self, row_id):
        with self.connection:
            self.connection.execute('DELETE FROM blitz_feed_outbox WHERE id=?', (row_id,))

    def _write_match(self, match, *, publish=True):
        data = match.to_dict()
        data['revision'] += 1
        cursor = self.connection.execute(
            'UPDATE blitz_matches SET state=?, revision=?, payload=? WHERE id=? AND revision=?',
            (match.state, data['revision'], json.dumps(data), match.id, match.revision))
        if cursor.rowcount != 1:
            raise StateConflict('The match changed. Run your command again.')
        if publish:
            self._queue_board(match.id)
        return data['revision']

    def _queue_board(self, match_id):
        self.connection.execute('INSERT OR IGNORE INTO blitz_board_outbox VALUES (?)', (match_id,))

    def queue_board(self, match):
        with self.connection:
            self._queue_board(match.id)

    def pending_boards(self):
        return [self._decode(row) for row in self.connection.execute(
            'SELECT payload FROM blitz_matches JOIN blitz_board_outbox '
            'ON id=match_id ORDER BY created_at')]

    def mark_published(self, match):
        """Acknowledge only this revision, never a concurrent newer update."""
        with self.connection:
            self.connection.execute(
                'DELETE FROM blitz_board_outbox WHERE match_id=? AND EXISTS '
                '(SELECT 1 FROM blitz_matches WHERE id=? AND revision=?)',
                (match.id, match.id, match.revision))

    @staticmethod
    def _decode(row):
        return Match.from_dict(json.loads(row[0])) if row else None

    def get(self, match_id):
        return self._decode(self.connection.execute(
            'SELECT payload FROM blitz_matches WHERE id=?', (match_id,)).fetchone())

    def latest(self, guild_id, channel_id):
        return self._decode(self.connection.execute(
            'SELECT payload FROM blitz_matches WHERE guild_id=? AND channel_id=? '
            'ORDER BY created_at DESC LIMIT 1', (guild_id, channel_id)).fetchone())

    def previous_board(self, guild_id, channel_id, exclude_id):
        rows = self.connection.execute(
            'SELECT payload FROM blitz_matches WHERE guild_id=? AND channel_id=? AND id!=? '
            'ORDER BY created_at DESC', (guild_id, channel_id, exclude_id))
        for row in rows:
            match = self._decode(row)
            if match.message_id:
                return match
        return None

    def live(self):
        return [self._decode(row) for row in self.connection.execute(
            "SELECT payload FROM blitz_matches WHERE state IN ('scheduled','active','settling')")]

    def duel_history_ids(self, guild_id, user_id):
        rows = self.connection.execute("""
            SELECT id FROM blitz_matches
            WHERE guild_id=? AND state='finished'
              AND json_extract(payload,'$.context.kind') IN ('challenge','practice')
              AND json_extract(payload,'$.mode')='blitz'
              AND COALESCE(json_extract(payload,'$.demo'),0)=0
              AND json_extract(payload,'$.starts_at') IS NOT NULL
              AND json_extract(payload,'$.finished_at') IS NOT NULL
              AND (? = json_extract(payload,'$.teams.blue.players[0].user_id')
                   OR (json_extract(payload,'$.context.kind')='challenge'
                       AND ? = json_extract(payload,'$.teams.red.players[0].user_id')))
            ORDER BY json_extract(payload,'$.finished_at') DESC, rowid DESC
        """, (guild_id, user_id, user_id))
        return [mid for mid, in rows]

    def recent(self, limit=100):
        return [self._decode(row) for row in self.connection.execute(
            'SELECT payload FROM blitz_matches ORDER BY created_at DESC LIMIT ?', (limit,))]

    def for_views(self):
        """Restore every live board, even after more than 100 newer matches."""
        matches = {m.id: m for m in self.recent()}
        for row in self.connection.execute(
                "SELECT payload FROM blitz_matches WHERE state IN ('scheduled','active','settling')"):
            match = self._decode(row)
            matches[match.id] = match
        return list(matches.values())

    def setup_prefs(self, guild_id, user_id):
        row = self.connection.execute('SELECT payload FROM blitz_setup_prefs WHERE guild_id=? AND user_id=?',
                                      (guild_id, user_id)).fetchone()
        try:
            data = json.loads(row[0]) if row else {}
        except ValueError:
            data = {}
        return data if isinstance(data, dict) else {}

    def save_setup_prefs(self, guild_id, user_id, data):
        with self.connection:
            self.connection.execute(
                'INSERT INTO blitz_setup_prefs (guild_id, user_id, payload) VALUES (?, ?, ?) '
                'ON CONFLICT(guild_id, user_id) DO UPDATE SET payload=excluded.payload',
                (guild_id, user_id, json.dumps(data)))
