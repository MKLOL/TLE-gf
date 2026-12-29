"""Durable invitations, result receipts and per-server Elo."""
import json
import sqlite3
import time
from collections import defaultdict

from .model import BlitzError
from .ratings import INITIAL_RATING, changes


class CompetitionStore:
    def _init_competitions(self):
        self.connection.executescript('''
            CREATE TABLE IF NOT EXISTS blitz_competitions (
                id TEXT PRIMARY KEY, kind TEXT NOT NULL, guild_id INTEGER NOT NULL,
                channel_id INTEGER NOT NULL, state TEXT NOT NULL, revision INTEGER NOT NULL,
                created_at REAL NOT NULL, payload TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS blitz_challenge_state
                ON blitz_competitions(state, guild_id, created_at);
            CREATE TABLE IF NOT EXISTS blitz_competition_outbox (id TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS blitz_ratings (
                guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL, ladder TEXT NOT NULL,
                rating INTEGER NOT NULL, games INTEGER NOT NULL DEFAULT 0,
                wins INTEGER NOT NULL DEFAULT 0, draws INTEGER NOT NULL DEFAULT 0,
                losses INTEGER NOT NULL DEFAULT 0, updated_at REAL NOT NULL,
                PRIMARY KEY (guild_id,user_id,ladder)
            );
            CREATE TABLE IF NOT EXISTS blitz_results (
                game_id TEXT PRIMARY KEY, guild_id INTEGER NOT NULL,
                created_at REAL NOT NULL, payload TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS blitz_result_history ON blitz_results(guild_id, created_at);
        ''')

    def create_competition(self, document):
        with self.connection:
            self._insert_competition(document)

    def _insert_competition(self, document):
        try:
            self.connection.execute('INSERT INTO blitz_competitions VALUES (?,?,?,?,?,?,?,?)',
                (document['id'], document['kind'], document['guild_id'], document['channel_id'],
                 document['state'], document['revision'], document['created_at'], json.dumps(document)))
            self._queue_competition(document['id'])
        except sqlite3.IntegrityError as exc:
            raise BlitzError('Could not reserve an invitation ID. Please try again.') from exc

    def _write_competition(self, document):
        from .store import StateConflict

        data = dict(document, revision=document['revision'] + 1)
        result = self.connection.execute(
            'UPDATE blitz_competitions SET state=?,revision=?,payload=? WHERE id=? AND revision=?',
            (data['state'], data['revision'], json.dumps(data), data['id'], document['revision']))
        if result.rowcount != 1:
            raise StateConflict('This invitation changed. Please try again.')
        self._queue_competition(data['id'])
        return data['revision']

    def save_competition(self, document):
        with self.connection:
            revision = self._write_competition(document)
        document['revision'] = revision

    def competition(self, competition_id, guild_id=None):
        row = self.connection.execute('SELECT payload FROM blitz_competitions WHERE id=?',
                                      (competition_id.upper(),)).fetchone()
        data = json.loads(row[0]) if row else None
        return data if data and (guild_id is None or data['guild_id'] == guild_id) else None

    def competitions(self, *, guild_id=None, kind=None, states=None, limit=100):
        clauses, params = [], []
        for key, value in (('guild_id', guild_id), ('kind', kind)):
            if value is not None:
                clauses.append(f'{key}=?')
                params.append(value)
        if states:
            clauses.append('state IN (' + ','.join('?' for _ in states) + ')')
            params.extend(states)
        where = ' WHERE ' + ' AND '.join(clauses) if clauses else ''
        rows = self.connection.execute('SELECT payload FROM blitz_competitions' + where +
            ' ORDER BY created_at DESC LIMIT ?', (*params, limit))
        return [json.loads(row[0]) for row in rows]

    def _queue_competition(self, competition_id):
        self.connection.execute('INSERT OR IGNORE INTO blitz_competition_outbox VALUES (?)',
                                (competition_id,))

    def pending_competitions(self):
        return [json.loads(row[0]) for row in self.connection.execute(
            'SELECT payload FROM blitz_competitions JOIN blitz_competition_outbox USING(id) '
            'ORDER BY created_at')]

    def mark_competition_published(self, document):
        with self.connection:
            self.connection.execute('DELETE FROM blitz_competition_outbox WHERE id=? '
                'AND EXISTS (SELECT 1 FROM blitz_competitions WHERE id=? AND revision=?)',
                (document['id'], document['id'], document['revision']))

    def rating(self, guild_id, user_id, ladder='blitz'):
        row = self.connection.execute('SELECT rating,games,wins,draws,losses FROM blitz_ratings '
            'WHERE guild_id=? AND user_id=? AND ladder=?', (guild_id, user_id, ladder)).fetchone()
        return dict(zip(('rating', 'games', 'wins', 'draws', 'losses'), row or (INITIAL_RATING, 0, 0, 0, 0)))

    def rating_history(self, guild_id, user_ids, ladder='blitz'):
        """One tick per rated duel involving at least one selected player."""
        ids = [str(uid) for uid in user_ids]
        placeholders = ','.join('?' for _ in ids)
        rows = self.connection.execute(f"""
            SELECT r.rowid, player.key, json_extract(player.value, '$.after')
            FROM blitz_results AS r, json_each(r.payload, '$.changes') AS player
            WHERE r.guild_id=? AND json_extract(r.payload, '$.ladder')=?
              AND json_extract(r.payload, '$.rated')=1 AND player.key IN ({placeholders})
            ORDER BY r.created_at, r.rowid
        """, (guild_id, ladder, *ids))
        history = defaultdict(list)
        previous, tick = None, -1
        for game, user, rating in rows:
            if game != previous:
                previous = game
                tick += 1
            history[int(user)].append((tick, rating))
        return history

    def leaderboard(self, guild_id, ladder='blitz', page=1):
        if page < 1:
            raise BlitzError('Pages start at 1.')
        return self.connection.execute(
            'SELECT user_id,rating,games,wins,draws,losses FROM blitz_ratings '
            'WHERE guild_id=? AND ladder=? AND games>0 ORDER BY rating DESC,wins DESC,user_id '
            'LIMIT 20 OFFSET ?', (guild_id, ladder, (page - 1) * 20)).fetchall()

    def result_receipt(self, game_id):
        row = self.connection.execute('SELECT payload FROM blitz_results WHERE game_id=?', (game_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def unsettled_games(self):
        return [self._decode(row) for row in self.connection.execute(
            "SELECT payload FROM blitz_matches WHERE state IN ('finished','cancelled') "
            "AND json_extract(payload,'$.context.competition_id') IS NOT NULL "
            'AND NOT EXISTS (SELECT 1 FROM blitz_results WHERE game_id=blitz_matches.id) '
            'ORDER BY created_at')]

    def commit_result(self, match, document=None, *, rated=True):
        """Record the outcome and apply Elo in one transaction, exactly once."""
        if match.state not in ('finished', 'cancelled'):
            raise BlitzError('Only a completed game can receive a rating result.')
        receipt = self.result_receipt(match.id)
        if receipt:
            return receipt
        ladder = match.context.get('ladder', 'blitz')
        sides = {key: [p.user_id for p in team.players] for key, team in match.teams.items()}
        is_rated = rated and match.state == 'finished' and match.context.get('rated', False)
        receipt = {'game_id': match.id, 'ladder': ladder, 'rated': is_rated,
                   'winner': match.winner, 'changes': {}, 'time': time.time()}
        old_context = dict(match.context)
        try:
            with self.connection:
                if is_rated:
                    current = {uid: self.rating(match.guild_id, uid, ladder)['rating']
                               for users in sides.values() for uid in users}
                    deltas = changes(sides, current, match.winner)
                    for uid, value in deltas.items():
                        self.connection.execute('''INSERT INTO blitz_ratings VALUES (?,?,?,?,1,?,?,?,?)
                            ON CONFLICT(guild_id,user_id,ladder) DO UPDATE SET rating=excluded.rating,
                            games=games+1,wins=wins+excluded.wins,draws=draws+excluded.draws,
                            losses=losses+excluded.losses,updated_at=excluded.updated_at''',
                            (match.guild_id, uid, ladder, value['after'], int(value['result'] == 'win'),
                             int(value['result'] == 'draw'), int(value['result'] == 'loss'), receipt['time']))
                    receipt['changes'] = {str(uid): value for uid, value in deltas.items()}
                if document is not None:
                    revision = self._write_competition(document)
                match.context['result'] = receipt
                match_revision = self._write_match(match)
                self.connection.execute('INSERT INTO blitz_results VALUES (?,?,?,?)',
                    (match.id, match.guild_id, receipt['time'], json.dumps(receipt)))
        except Exception:
            match.context = old_context
            raise
        match.revision = match_revision
        if document is not None:
            document['revision'] = revision
        return receipt
