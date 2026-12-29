"""A manual clock and synthetic submissions. Only the production judge awards points."""
import random
from copy import copy, deepcopy
from dataclasses import dataclass, field

from tle.blitz import engine, judge, timing
from tle.blitz.model import BlitzError, Match, Player, Problem, Team, new_match
from tle.blitz.rules import LETTERS, point_label

VERDICTS = {'ac': 'OK', 'wa': 'WRONG_ANSWER', 'pending': 'TESTING',
            'tle': 'TIME_LIMIT_EXCEEDED', 're': 'RUNTIME_ERROR'}


def problems(match):
    """Generate an offline, reproducible pool. Fake IDs never turn into public problem links."""
    levels = match.blitz['ratings']
    return [Problem(-i, 'T', f'Sample {i}', level) for i, level in enumerate(levels, 1)]


def create(key, options):
    allowed = {'mode', 'duration_minutes', 'blitz'}
    if set(options) - allowed:
        raise BlitzError('Only game settings can be copied into a playtest.')
    match = new_match(*key, demo=True, feed_on=False, **deepcopy(options))
    match.teams = {side: Team(side.title(), i, [Player('test_' + side)])
                   for i, side in enumerate(('blue', 'red'))}
    engine.prepare(match, problems(match), [], 1000, random.Random(42))
    return Frame(match, match.starts_at)


def clock(seconds):
    return f'{int(seconds) // 60:02d}:{int(seconds) % 60:02d}'


def action_text(event):
    side, cell = event['team'].title(), event['square']
    return f'{side} won {cell} ({point_label(event["points"])})'


@dataclass
class Frame:
    """One undoable state. Never accept a stored game or a live player's identity."""
    match: Match
    now: int
    serial: int = 0
    waiting: list = field(default_factory=list)
    notes: tuple = ()

    def __post_init__(self):
        if not self.match.demo or self.match.context.keys() - {'pauses'} or self.match.message_id:
            raise BlitzError('Simulated submissions only work in a private playtest.')

    def fork(self):
        # The judge replaces problems and appends events. Neither historical
        # events nor Problem objects are mutated, even when a square changes.
        m = copy(self.match)
        m.tiles = [copy(t) for t in m.tiles]
        m.reserve = list(m.reserve)
        m.events = list(m.events)
        m.context = deepcopy(m.context)
        return Frame(m, self.now, self.serial, deepcopy(self.waiting), self.notes)

    @property
    def elapsed(self):
        return timing.elapsed(self.match, self.match.starts_at, self.now)

    def timers(self):
        """Clock targets in game-time order."""
        m = self.match
        if m.state != 'active':
            return []
        targets = []
        if m.duration_minutes:
            targets.append((m.ends_at, 'Deadline'))
        if m.next_at:
            targets.append((m.next_at, 'Skip break'))
        return sorted((t, label) for t, label in targets if self.now < t <= m.ends_at)

    def tick(self, through):
        """Process intermediate deadlines instead of revealing a replacement minutes too late."""
        m = self.match
        if m.state != 'active':
            raise BlitzError('Resolve the pending verdict or undo the last step.')
        until = min(through, m.ends_at)
        if until <= self.now:
            raise BlitzError('Advance by a positive amount.')
        while self.now < until and m.state == 'active':
            timers = self.timers()
            self.now = min(until, timers[0][0]) if timers else until
            self.judge()

    def jump(self, amount):
        timers = self.timers()
        m = self.match
        if amount == 'next':
            if not timers:
                raise BlitzError('No upcoming timer. Try +10s or +1m.')
            target = timers[0][0]
        elif amount == 'end':
            if not m.duration_minutes:
                raise BlitzError('This game has no time limit.')
            target = m.ends_at
        else:
            target = self.now + amount
        self.tick(target)

    def target(self, square):
        m = self.match
        tile = judge.current(m)
        if not tile:
            raise BlitzError('No open problem. Use the timer to skip the break or reach the deadline.')
        letter = LETTERS[len(m.events)]
        if square and square.upper() != letter:
            raise BlitzError(f'Only problem {letter} is open. Leave the square empty for Blitz.')
        return letter, tile

    def submit(self, side, square, verdict):
        m = self.match
        if side not in m.teams or verdict not in VERDICTS:
            raise BlitzError('Choose Blue or Red and a valid verdict.')
        if m.state != 'active':
            raise BlitzError('Submissions are closed. Resolve a pending verdict or undo a step.')
        if verdict == 'pending' and self.waiting:
            raise BlitzError('Resolve the pending verdict before adding another pending submission.')
        if len(self.waiting) >= 20:
            raise BlitzError('Resolve the pending verdict before adding more attempts.')
        label, tile = self.target(square)
        if tile.available_at > self.now:
            self.tick(tile.available_at)
            if m.state != 'active':
                raise BlitzError('Time runs out before the replacement opens. Jump to the deadline.')
        p = tile.problem
        self.serial += 1
        self.waiting.append(dict(id=self.serial, verdict=VERDICTS[verdict], creationTimeSeconds=self.now,
            author=dict(members=[dict(handle=m.teams[side].players[0].handle)]),
            problem=dict(contestId=p.contest_id, index=p.index, name=p.name)))
        self.judge()
        suffix = ' · queued' if self.waiting and verdict != 'pending' else ''
        return f'{side.title()} {verdict.upper()} {label}{suffix}'

    def resolve(self, verdict):
        if not self.waiting or verdict not in VERDICTS or verdict == 'pending':
            raise BlitzError('A pending submission is required. Resolve it as AC, WA, TLE or RE.')
        self.waiting[0]['verdict'] = VERDICTS[verdict]
        self.judge()

    def judge(self):
        m = self.match
        before = len(m.events)
        intermission = m.next_at
        engine.apply_submissions(m, self.waiting, self.now, grace=0)
        if self.waiting and (self.waiting[0]['verdict'] != 'TESTING' or m.state == 'finished'):
            self.waiting.clear()
        notes = list(self.notes)
        for e in m.events[before:]:
            notes.append(action_text(e))
        if intermission and m.next_at is None and judge.current(m):
            notes.append(f'Problem {LETTERS[len(m.events)]} opened')
        self.notes = tuple(notes)
