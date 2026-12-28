"""Common formatting for verdicts and match timestamps."""
import discord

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
    elapsed = timing.elapsed(match, match.starts_at, at)
    return f'`{elapsed // 60:02d}:{elapsed % 60:02d}`'
