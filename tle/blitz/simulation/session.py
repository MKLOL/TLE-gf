"""Reversible moves shared by playtest commands and buttons."""
import re
import time
from collections import OrderedDict
from contextlib import contextmanager
from copy import copy

from tle.blitz import rules
from tle.blitz.accounts import is_moderator
from tle.blitz.model import BlitzError

from .game import VERDICTS, clock, create

SIDES = {'b': 'blue', 'blue': 'blue', 'r': 'red', 'red': 'red'}
HISTORY = 64
EXPIRES = 1800


def settings(mode='blitz', minutes=None, preset=None):
    if mode != 'blitz':
        raise BlitzError('Choose Blitz.')
    name = (preset or 'Official').title()
    if name not in rules.PRESETS:
        raise BlitzError('Choose a Blitz division.')
    return rules.options(rules.PRESETS[name], minutes=40 if minutes is None else minutes)


def duration(raw):
    text = raw.lower().strip().lstrip('+')
    if text in ('next', 'end'):
        return text
    parts = re.fullmatch(r'(?:(\d{1,4})m)?(?:(\d{1,5})s?)?', text)
    if parts and any(parts.groups()):
        seconds = int(parts[1] or 0) * 60 + int(parts[2] or 0)
        if 0 < seconds <= 86400:
            return seconds
    raise BlitzError('Use a positive time up to 24 hours, like 10s, 3m or 1m30s, or next or end.')


def play(frame, step):
    parts = step.lower().split()
    if not parts:
        raise BlitzError('Enter a move.')
    frame.notes = ()
    if frame.match.state not in ('active', 'settling'):
        raise BlitzError('The playtest has ended. Undo a step or reset to try again.')
    if len(parts) == 1 and parts[0] not in SIDES:
        frame.jump(duration(parts[0]))
        return 'Clock advanced'
    if parts[0] == 'test' and len(parts) == 2:
        if not frame.waiting:
            raise BlitzError('Add a pending submission first.')
        if not re.fullmatch('[1-9][0-9]{0,5}', parts[1]):
            raise BlitzError('Use a positive test number, like test 5.')
        frame.waiting[0]['passedTestCount'] = int(parts[1]) - 1
        return f'Test {parts[1]}'
    if parts[0] == 'resolve' and len(parts) == 2:
        passed = frame.waiting[0].get('passedTestCount') if frame.waiting else None
        frame.resolve(parts[1])
        suffix = f' on test {passed + 1}' if passed is not None and parts[1] != 'ac' else ''
        return f'Pending → {parts[1].upper()}{suffix}'
    verdict = parts.pop(0) if parts[0] in VERDICTS else 'ac'
    if not 1 <= len(parts) <= 2 or parts[0] not in SIDES:
        raise BlitzError('Choose blue or red. Try blue or pending red.')
    side = SIDES[parts[0]]
    return frame.submit(side, parts[1] if len(parts) == 2 else None, verdict)


class Session:
    """Edits use copy-on-write. A failed sequence cannot partially change a board."""
    def __init__(self, key, options):
        self.key = key
        self.initial = self.frame = create(key, options)
        self.history = []
        self.side = 'blue'
        self.verdict = 'ac'
        self.token = object()
        self.touched = time.monotonic()

    @property
    def match(self):
        return self.frame.match

    def edited(self, action, value=''):
        result = copy(self)
        result.history = list(self.history)
        result.token = object()
        if action == 'undo':
            if not result.history:
                raise BlitzError('Nothing to undo yet.')
            result.frame = result.history.pop()[0]
        elif action == 'reset':
            result.frame, result.history = self.initial, []
            result.side = 'blue'
        elif action == 'verdict' and value in VERDICTS and self.match.state == 'active':
            if value == 'pending' and self.frame.waiting:
                raise BlitzError('Resolve the earlier submission first.')
            result.verdict = value
        elif action == 'run':
            result.run(value)
        elif action == 'time':
            duration(value)
            result.step(value.strip())
        elif action != 'board':
            raise BlitzError('Use the controls on the current playtest.')
        if action in ('run', 'reset', 'undo'):
            result.verdict = 'ac'
        result.touched = time.monotonic()
        return result

    def run(self, text):
        if not text.strip() or len(text) > 800:
            raise BlitzError('Enter a sequence of up to 800 characters.')
        if self.match.mode == 'blitz' and re.fullmatch('[br]{2,12}', text.strip(), re.I):
            for i, winner in enumerate(text.strip(), 1):
                if self.match.next_at:
                    self.step('next', i)
                self.step(winner, i)
            return
        steps = [item.strip() for item in re.split(r'[,;\n]+', text) if item.strip()]
        if not 1 <= len(steps) <= HISTORY:
            raise BlitzError(f'Enter 1–{HISTORY} moves separated by commas or new lines.')
        for i, step in enumerate(steps, 1):
            self.step(step, i)

    def step(self, step, index=None):
        following = self.frame.fork()
        try:
            command = play(following, step)
        except BlitzError as exc:
            if index is None:
                raise
            raise BlitzError(f'Move {index} failed. {exc} No moves applied.') from None
        notes = following.notes
        if notes and (command == 'Clock advanced' or ' AC ' in command):
            command = ''
        description = ' · '.join(filter(None, (command, *notes)))
        entry = f'`{clock(following.elapsed)}` {description}'
        self.history.append((self.frame, entry))
        self.history = self.history[-HISTORY:]
        self.frame = following


class Sessions:
    """At most one private position per user, channel and server. Never backed by the live store."""
    def __init__(self):
        self.rows = OrderedDict()
        self.command = '/blitz debug'

    def check(self, actor):
        if not is_moderator(actor):
            raise BlitzError('Only an Admin or Moderator can simulate a Blitz duel.')

    def get(self, key, *, expected=None):
        row = self.rows.get(key)
        if not row or time.monotonic() - row.touched >= EXPIRES:
            self.rows.pop(key, None)
            raise BlitzError(f'Start a private playtest here with {self.command} start.')
        if expected is not None and row.token is not expected:
            raise BlitzError(f'That panel is out of date. Use the latest one or {self.command} board.')
        return row

    def close(self, key, expected=None):
        self.get(key, expected=expected)
        del self.rows[key]

    @contextmanager
    def publish(self, row):
        """Reserve this version before awaiting Discord. Roll back a failed delivery only if still current."""
        previous = self.rows.get(row.key)
        self.put(row)
        try:
            yield
        except BaseException:
            if self.rows.get(row.key) is row:
                if previous is None:
                    del self.rows[row.key]
                else:
                    self.rows[row.key] = previous
            raise

    def put(self, row):
        now = time.monotonic()
        for key, prior in list(self.rows.items()):
            if now - prior.touched >= EXPIRES:
                del self.rows[key]
        self.rows[row.key] = row
        self.rows.move_to_end(row.key)
        while len(self.rows) > 64:
            self.rows.popitem(last=False)
