"""Deterministic game rules. Network reads and Discord writes live elsewhere."""
import random

RECENCY_PICKS = 10


def newer_first(problems, rng, *, limit=None):
    """Reorder oldest-first problems so newer ones tend to come first.

    Each place takes the newest of ten random picks from what is left, so a
    problem's chance grows steeply with how recent it is: about three quarters of
    picks land in the newest eighth of the list and almost none in the older half,
    yet any problem can still come up.
    """
    remaining, ordered = list(problems), []
    while remaining and (limit is None or len(ordered) < limit):
        ordered.append(remaining.pop(max(rng.randrange(len(remaining)) for _ in range(RECENCY_PICKS))))
    return ordered


def prepare(match, problems, attempts, now, rng=None):
    """Only expose unique, rated, previously unattempted problems, favouring newer ones.

    `problems` arrives oldest contest first (CodeforcesClient.problems sorts it).
    """
    attempted_keys = {submission_key(s) for s in attempts}
    attempted_names = {s.get('problem', {}).get('name') for s in attempts}
    seen_keys, seen_names = set(), set()
    eligible = []
    for problem in problems:
        if (problem.key in attempted_keys or problem.name in attempted_names or
                problem.key in seen_keys or problem.name in seen_names):
            continue
        seen_keys.add(problem.key)
        seen_names.add(problem.name)
        eligible.append(problem)
    rng = rng or random.SystemRandom()
    from tle.blitz.judge import prepare as prepare_blitz
    return prepare_blitz(match, eligible, now, rng)


def submission_key(submission):
    problem = submission.get('problem', {})
    return f"{problem.get('contestId')}/{problem.get('index')}"


def submission_team(match, submission):
    """Reject outsider/team-account solves; every author must be on one roster."""
    members = submission.get('author', {}).get('members', [])
    if not members or submission.get('author', {}).get('ghost'):
        return None
    roster = {p.handle.casefold(): key for key, t in match.teams.items() for p in t.players}
    owners = {roster.get(m.get('handle', '').casefold()) for m in members}
    return next(iter(owners)) if len(owners) == 1 and None not in owners else None


def finish(match, now, reason, winner=None):
    match.state = 'finished'
    match.finished_at = now
    match.finish_reason = reason
    match.winner = winner
    match.reserve = []


def apply_submissions(match, submissions, now, grace=3, observed_before=None, *, blitz_verdicts=None):
    """Apply one complete poll across every roster, ordered by (time, ID).

    Pending eligible verdicts form a barrier: an earlier submission must finish
    judging before a later claim or final result can be committed. Replacements
    only accept submissions made after the replacement is exposed.
    """
    if match.state not in ('active', 'settling') or now < match.starts_at:
        return False
    from tle.blitz.judge import apply
    return apply(match, submissions, now, grace, observed_before, verdicts=blitz_verdicts)
