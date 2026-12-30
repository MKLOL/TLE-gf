"""Live moderator clock controls. All updates run under the duel thread lock."""
import re

from . import judge, timing
from .model import BlitzError

CONTROLS = {
    'clock': ('', 'Show elapsed and remaining time'),
    'add_time': ('5m', 'Extend the deadline by 5 minutes'),
    'rewind': ('12:30', 'Set elapsed time back to 12 min 30 sec'),
}


def parse_time(value):
    """Accept a whole number of minutes, explicit seconds or minutes, or MM:SS."""
    if parts := re.fullmatch(r'([0-9]{1,5}):([0-5][0-9])', value):
        return int(parts[1]) * 60 + int(parts[2])
    if parts := re.fullmatch(r'([0-9]{1,5})([ms]?)', value.lower()):
        return int(parts[1]) * (1 if parts[2] == 's' else 60)
    raise BlitzError('Use minutes (5 or 5m), seconds (30s), or MM:SS (12:30).')


def mmss(seconds):
    return f'{seconds // 60:02d}:{seconds % 60:02d}'


def control(match, action, value, actor, now):
    if match.state != 'active':
        raise BlitzError('This duel is not active.')
    stamp = match.context.get('paused_at', int(now))
    if pauses := match.context.get('pauses'):
        stamp = max(stamp, pauses[-1][1])
    # The clock is already held if the preflight runs past the end of a break.
    if timing.delivering(match):
        stamp = match.tiles[-1].available_at
    elif judge.waiting(match):
        stamp = min(stamp, match.next_at)
    if not match.starts_at <= stamp < match.ends_at:
        raise BlitzError('This duel is not active.')
    elapsed = timing.game_elapsed(match, stamp)
    left = int(match.ends_at - stamp)
    if action == 'clock':
        held = timing.paused(match) or timing.delivering(match) or (judge.waiting(match) and now >= match.next_at)
        status = 'Paused · ' if held else ''
        return f'{status}`{mmss(elapsed)}` elapsed · `{mmss(left)}` left'

    seconds = parse_time(value)
    if action == 'add_time':
        if not 0 < seconds <= 240 * 60:
            raise BlitzError('Add between 1 second and 240 minutes at a time.')
        delta = seconds
        note = f'Added `{mmss(delta)}`'
    elif action == 'rewind':
        if seconds >= elapsed:
            raise BlitzError(f'Choose an elapsed time earlier than `{mmss(elapsed)}`.')
        delta = elapsed - seconds
        note = f'Rewound `{mmss(elapsed)}` → `{mmss(seconds)}`'
    else:
        raise BlitzError('Unknown clock control.')

    # Keep real CF timestamps, the next opening and the original lineup intact.
    # Only rewinds change the displayed elapsed clock. Extensions add budget.
    match.ends_at += delta
    match.context.setdefault('clock_edits', []).append(dict(
        action=action, actor=actor, at=now, stamp=stamp, seconds=seconds, previous=elapsed))
    return f'{note} · `{mmss(left + delta)}` left · <@{actor}>'
