"""Common formatting for verdicts and match timestamps."""
import discord

from .rules import LETTERS

OPENING_PREFIX = '**[Problem '
CANCELLED = '**Match cancelled** · Ratings unchanged'

TESTED = ('WRONG_ANSWER', 'TIME_LIMIT_EXCEEDED', 'MEMORY_LIMIT_EXCEEDED',
          'RUNTIME_ERROR', 'IDLENESS_LIMIT_EXCEEDED')


def clean(value):
    return discord.utils.escape_markdown(str(value))


def verdict_text(submission):
    verdict = submission.get('verdict') or 'TESTING'
    text = verdict.replace('_', ' ').capitalize()
    if verdict in TESTED and submission.get('passedTestCount') is not None:
        text += f' on test {submission["passedTestCount"] + 1}'
    return text


def clock(match, at):
    """Game time of a moment, like `07:42`, counted from the start."""
    from tle.blitz import timing
    elapsed = timing.game_elapsed(match, at)
    return f'`{elapsed // 60:02d}:{elapsed % 60:02d}`'


def duel_users(match):
    if not match or match.demo or match.mode != 'blitz' or match.context.get('kind') != 'challenge':
        return []
    ids = [p.user_id for team in match.teams.values() for p in team.players]
    return ids if len(ids) == 2 and all(ids) else []


def player_tags(users):
    return ' '.join(f'<@{uid}>' for uid in users)


def opening_line(match):
    users = duel_users(match)
    if (not users or not match.feed_on or match.state != 'active'
            or len(match.tiles) != len(match.events) + 1):
        return None
    letter = LETTERS[len(match.events)]
    problem = match.tiles[-1].problem
    return f'{OPENING_PREFIX}{letter}](<{problem.url}>)** is open.  {player_tags(users)}'
