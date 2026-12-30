"""Moderator corrections to revealed problems in a live Blitz duel."""
import re

from . import judge, rules, timing
from .feed import clean
from .model import BlitzError

CONTROLS = {
    'award': ('A @player', 'Give the problem’s points to either player'),
    'void': ('A', 'Close the problem with no points'),
    'restore': ('A', 'Restore the original Codeforces result'),
}
PREFIX = '**Ruling · '


def player_side(match, value):
    mention = re.fullmatch(r'<@!?(\d+)>', value)
    sides = set()
    for side, team in match.teams.items():
        for p in team.players:
            if mention:
                if str(p.user_id) == mention[1]:
                    sides.add(side)
            elif value.casefold() in (side, p.handle.casefold()):
                sides.add(side)
    if len(sides) != 1:
        raise BlitzError('Mention one of the two players or use their Codeforces handle.')
    return sides.pop()


def rule(match, action, problem, player, actor, now):
    stamp = match.context.get('paused_at', now)
    if not match.starts_at <= stamp < match.ends_at:
        raise BlitzError('This duel is not active.')
    letter = problem.upper()
    if len(letter) != 1 or letter not in rules.LETTERS or bool(player) != (action == 'award'):
        raise BlitzError(f'Use `;blitz duel {action} {CONTROLS[action][0]}`.')
    index = rules.LETTERS.index(letter)
    if index >= len(match.tiles) or stamp < match.tiles[index].available_at:
        raise BlitzError('Choose the current problem or an earlier one.')

    tile = match.tiles[index]
    before = match.events[index] if index < len(match.events) else None
    # Keep the real submission and its timestamp for restoration, without
    # attributing either to the recipient of a manual award.
    original = next((r['before'] for r in match.context.get('rulings', ())
                     if r['square'] == letter), before)
    if action == 'restore':
        if not original or original.get('action') != 'score':
            raise BlitzError('No original Codeforces result for this problem. Use award or void.')
        side = original['team']
    else:
        side = player_side(match, player) if action == 'award' else None
    if before and before['team'] == side:
        raise BlitzError(f'Problem {letter} already has that result.')

    points = match.blitz['points'][index] if side else 0
    if original and original['team'] == side:
        event = original
    else:
        event = dict(square=letter, team=side, points=points, time=before['time'] if before else stamp,
                     problem=tile.problem.key, rating=tile.problem.rating, action=action)
    match.context.setdefault('rulings', []).append(dict(
        square=letter, actor=actor, at=now, action=action, before=before, team=side))
    tile.owner, tile.locked = side, True
    if before:
        # The current problem, pending submissions and break must stay intact.
        match.events[index] = event
    else:
        match.context.pop('queued_attempts', None)
        match.context.pop('pending_at', None)
        match.events.append(event)
        if timing.paused(match) and len(match.events) == len(match.blitz['points']):
            timing.resume(match, now)
            match.context.pop('player_pause', None)
            stamp = now
        # Codeforces uses whole seconds. A ruling has no judging delay to
        # refund, so don't leave a fractional pause in the elapsed clock.
        judge.advance(match, int(stamp), stamp, checked=False)

    def label(team):
        return clean(match.teams[team].shown) if team else 'No points'

    change = f'{label(before["team"])} → ' if before else ''
    change += f'{label(side)} ({rules.point_label(points)})' if side else 'Voided'
    return f'{PREFIX}{letter}**  {change}  ·  <@{actor}>'
