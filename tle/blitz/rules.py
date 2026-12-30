"""Blitz lineups and scoring."""
import re

from tle.blitz.model import BlitzError

from .season import DIVISIONS

# Proposed tournament lineups. Every match takes its own validated copy.
DIVISION_RATINGS = {
    'D1': [1000, 1200, 1400, 1600, 1800, 2000, 2200],
    'D2': [1000, 1200, 1400, 1600, 1700, 1800, 1900],
    'D3': [900, 1100, 1300, 1400, 1500, 1600, 1700],
    'D4': [900, 1000, 1100, 1200, 1300, 1400, 1500],
}

PRESETS = {**DIVISION_RATINGS, 'Official': DIVISION_RATINGS['D1']}
DUEL_COUNTDOWN = 15
ACCENT = 0xFFC452
LETTERS = 'ABCDEFGHIJKL'
POINTS_LABEL = 'Points (leave blank for Tourney scoring)'


def cup_points(count):
    return [2 if i == 0 else 3 if i == 1 else 2 * i for i in range(count)]


def schedule(ratings=None, points=None, pause=60):
    ratings = PRESETS['Official'] if ratings is None else ratings
    return dict(ratings=list(ratings), points=cup_points(len(ratings)) if points is None else list(points),
                pause=pause)


def validate(config, minutes):
    ratings, points, pause = (config[key] for key in ('ratings', 'points', 'pause'))
    if not 1 <= len(ratings) <= len(LETTERS):
        raise BlitzError('Choose 1–12 problems. Enter one rating per problem.')
    if any(type(r) is not int or r % 100 or not 800 <= r <= 3500 for r in ratings):
        raise BlitzError('Use Codeforces ratings from 800 to 3500 in steps of 100.')
    if len(points) != len(ratings) or any(type(p) is not int or not 1 <= p <= 99 for p in points):
        default = ' '.join(map(str, cup_points(len(ratings))))
        raise BlitzError(f'Enter one score from 1 to 99 per problem or leave points blank for Tourney scoring (`{default}`).')
    if type(minutes) is not int or not 5 <= minutes <= 240:
        raise BlitzError('Choose a match length of 5–240 minutes.')
    if type(pause) is not int or not 0 <= pause <= 300:
        raise BlitzError('Choose a break of 0–300 seconds.')
    if pause * (len(ratings) - 1) >= minutes * 60:
        raise BlitzError('Breaks alone would use the entire match. Shorten them or add more time.')


def options(ratings=None, points=None, pause=60, minutes=40):
    config = schedule(ratings, points, pause)
    validate(config, minutes)
    return dict(mode='blitz', duration_minutes=minutes, blitz=config)


def parse(ratings, points, minutes, pause):
    def numbers(value):
        return [int(s) for s in re.split(r'[,\s]+', value.strip())] if value.strip() else []
    try:
        levels, scores, duration, seconds = numbers(ratings), numbers(points), int(minutes), int(pause)
    except ValueError as exc:
        raise BlitzError('Use whole numbers. Separate ratings and points with spaces or commas.') from exc
    return options(levels, scores or None, seconds, duration)


def preset_name(config):
    if config['points'] != cup_points(len(config['ratings'])):
        return 'Custom'
    return next((key for key in DIVISIONS if DIVISION_RATINGS[key] == config['ratings']), 'Custom')


def point_label(value):
    return f'{value} pt{"s" if value != 1 else ""}'


def summary(o):
    config = o['blitz']
    n = len(config['ratings'])
    pause = config['pause']
    duration = f'{o["duration_minutes"]} min'
    extra = sum(edit['seconds'] for edit in o.get('context', {}).get('clock_edits', ())
                if edit['action'] == 'add_time')
    if extra:
        minutes, seconds = divmod(o['duration_minutes'] * 60 + extra, 60)
        duration = f'{minutes} min' + (f' {seconds}s' if seconds else '')
    if n > 1:
        duration += f' with {pause}s breaks' if pause else ' with no breaks'
    return f'{n} problem{"s" if n != 1 else ""} in {duration} ({point_label(sum(config["points"]))})'
