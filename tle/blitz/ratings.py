"""Blitz Elo: the same 1500 baseline and K=60 as TLE duels."""
from .model import BlitzError

INITIAL_RATING = 1500
K_FACTOR = 60


def changes(sides, current, winner=None):
    """Equal teams use their mean rating; each teammate gets the same delta."""
    if len(sides) != 2:
        raise BlitzError('Rated Blitz needs exactly two sides.')
    left, right = list(sides)
    users = [user_id for side in sides.values() for user_id in side]
    if (not sides[left] or len(sides[left]) != len(sides[right]) or
            any(user is None for user in users) or len(set(users)) != len(users)):
        raise BlitzError('Rated Blitz needs equal teams with distinct Discord members.')
    if winner is not None and winner not in sides:
        raise BlitzError('Unknown winning side.')
    average = {key: sum(current.get(user, INITIAL_RATING) for user in team) / len(team)
               for key, team in sides.items()}
    exponent = max(-10, min(10, (average[right] - average[left]) / 400))
    expected = 1 / (1 + 10 ** exponent)
    score = 0.5 if winner is None else float(winner == left)
    delta = round(K_FACTOR * (score - expected))
    return {user: {'before': current.get(user, INITIAL_RATING),
                   'after': current.get(user, INITIAL_RATING) + (delta if key == left else -delta),
                   'delta': delta if key == left else -delta,
                   'result': 'draw' if winner is None else 'win' if key == winner else 'loss'}
            for key, team in sides.items() for user in team}
