"""Keep a single Discord message for each in-flight Codeforces submission."""
from dataclasses import dataclass

import discord

PENDING = (None, 'SUBMITTED', 'TESTING')


@dataclass(frozen=True)
class Attempt:
    sid: int
    text: str
    # A normal message is required to notify both players after an AC.
    notification: str = ''


def status(verdict, passed):
    if verdict in (None, 'SUBMITTED'):
        return 'Queued'
    if verdict != 'TESTING':
        return 'Awaiting confirmation'
    if passed is None or passed < 0:
        return 'Running'
    # Codeforces reports the *completed* count, not the current test ID.
    return f'Running on test {passed + 1}'


def pending_lines(match):
    from .display import attempt_line

    queued = match.context.get('queued_attempts')
    if (not queued or match.demo or not match.feed_on or match.state not in ('active', 'settling')
            or not match.tiles or len(match.tiles) <= len(match.events)
            or match.tiles[-1].problem.key != queued['problem']):
        return
    for sid, stamp, side, verdict, tests in queued['rows']:
        # Do not reveal a later verdict while an earlier submission can still win.
        label = status(verdict, tests)
        text = '-# ' + attempt_line(match, len(match.events), side, stamp, f'**{label}**')
        yield sid, text, verdict in PENDING
        if verdict == 'OK':
            break


class ProgressStore:
    def _init_progress(self):
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS blitz_live_verdicts (
                match_id TEXT NOT NULL, submission_id INTEGER NOT NULL,
                message_id INTEGER, feed_id INTEGER UNIQUE, text TEXT NOT NULL,
                terminal INTEGER NOT NULL, notification TEXT NOT NULL,
                PRIMARY KEY(match_id, submission_id)
            )""")

    def _queue_lines(self, match, lines):
        db = self.connection
        active = {sid: (text, row) for sid, text, row in db.execute(
            'SELECT submission_id,text,feed_id FROM blitz_live_verdicts WHERE match_id=? AND terminal=0',
            (match.id,))}

        def enqueue(text):
            return db.execute('INSERT INTO blitz_feed_outbox (match_id,channel_id,text) VALUES (?,?,?)',
                              (match.id, match.channel_id, text)).lastrowid

        def update(sid, text, *, terminal=False, notification=''):
            previous, row = active.pop(sid, (None, None))
            if text == previous and not terminal:
                return
            if row is not None:
                # Replace queued progress instead of replaying stale tests after downtime.
                db.execute('DELETE FROM blitz_feed_outbox WHERE id=?', (row,))
            db.execute("""INSERT INTO blitz_live_verdicts
                       (match_id,submission_id,feed_id,text,terminal,notification) VALUES (?,?,?,?,?,?)
                       ON CONFLICT(match_id,submission_id) DO UPDATE SET
                       feed_id=excluded.feed_id,text=excluded.text,terminal=excluded.terminal,
                       notification=excluded.notification""",
                       (match.id, sid, enqueue(text), text, terminal, notification))

        for line in lines:
            if not isinstance(line, Attempt):
                enqueue(line)
            elif line.sid in active or line.notification:
                # Keep the winning submission ID for the standings even if
                # the first poll already returned AC.
                update(line.sid, line.text, terminal=True, notification=line.notification)
            else:
                enqueue(line.text)
        for sid, text, running in pending_lines(match):
            if sid in active or (running and sid not in match.feed_seen):
                update(sid, text)
        # A different attempt won, a practice problem was skipped or play ended.
        for sid, (text, _) in list(active.items()):
            prefix, _, _ = text.rpartition('  **')
            update(sid, prefix + '  **Closed · no score**', terminal=True)

    def progress_for(self, row):
        return self.connection.execute(
            'SELECT submission_id,message_id,terminal,notification FROM blitz_live_verdicts WHERE feed_id=?',
            (row,)).fetchone()

    def acknowledge_progress(self, match_id, row, sid, message_id):
        with self.connection as db:
            # A newer verdict may have replaced this row during the Discord request.
            db.execute('UPDATE blitz_live_verdicts SET message_id=? WHERE match_id=? AND submission_id=?',
                       (message_id, match_id, sid))
            db.execute('DELETE FROM blitz_live_verdicts WHERE feed_id=? AND terminal=1', (row,))
            db.execute('UPDATE blitz_live_verdicts SET feed_id=NULL WHERE feed_id=?', (row,))
            db.execute('DELETE FROM blitz_feed_outbox WHERE id=?', (row,))


async def deliver_progress(channel, text, nonce, progress, mentions, *, table=None):
    from .standings import deliver

    _, message_id, terminal, notification = progress
    silent = discord.AllowedMentions.none()
    if message_id:
        try:
            message = channel.get_partial_message(message_id)
            await message.edit(content=text.split('   <@', 1)[0], allowed_mentions=silent)
        except discord.NotFound:
            message_id = None
        else:
            if not notification:
                return message_id
            text = notification
    if notification:
        # Edits don't ping. Attach the standings to the one new solve message.
        await deliver(channel.send, table=table, content=text, nonce=nonce, allowed_mentions=mentions)
        return message_id
    if terminal and text.endswith('**Closed · no score**'):
        return None
    message = await channel.send(text, nonce=nonce, allowed_mentions=mentions, suppress_embeds=True,
                                 silent=not terminal)
    return message.id
