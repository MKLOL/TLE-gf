"""Ready-to-run move lists for a fresh board. Use the same parser as /blitz debug run."""
from tle.blitz.rules import cup_points


def close_finish(points):
    """Find the closest achievable score split for a custom Blitz lineup."""
    if points == cup_points(7):
        return 'RRBBRRB'  # The 23–22 example from /blitz debug help.
    splits = {0: ''}
    for score in points:
        choices = {}
        for blue, script in splits.items():
            choices[blue + score] = script + 'B'
            choices[blue] = script + 'R'
        splits = choices
    total = sum(points)
    return splits[min(splits, key=lambda blue: abs(2 * blue - total))]


def scenarios(match):
    """Each entry has a menu label, a short explanation and an executable script."""
    m = match
    race = 'pending b, 5s, r'
    race = f'{m.duration_minutes * 60 - 10}s, {race}, end'
    cases = [('Photo finish', 'Resolve Blue’s verdict after time runs out. Red has an AC waiting.', race)]
    points = m.blitz['points']
    if len(points) > 1:
        winners = close_finish(points)
        cases.insert(0, ('Close finish', f'Play all {len(points)} problems and skip breaks · {winners}', winners))
    if points == cup_points(7) and m.blitz['pause'] == 60 and m.duration_minutes >= 23:
        cases.insert(1, ('Race for F', 'Red leads 13–10 at 21:18. Blue can take the lead on F.',
                         '92s,r,136s,r,152s,b,275s,b,320s,r,303s'))
    cases.append(('Wrong answer', 'Blue misses. Red gets the points ten seconds later.', 'wa b, 10s, r'))
    cases.append(('Verdict race', 'Try TLE, RE, WA and AC on the same problem.',
                  'tle b, 5s, re r, 5s, wa b, 5s, b'))
    return cases
