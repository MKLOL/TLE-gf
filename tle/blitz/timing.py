"""Keep Codeforces timestamps absolute while the Blitz clock can be stopped."""
import math

import discord

from tle.blitz.model import BlitzError


def paused(match):
    return match.state == 'active' and 'paused_at' in match.context


def delivering(match):
    return bool(match and match.state == 'active' and match.context.get('unpublished_problem'))


async def confirmed_opening(channel, match, now):
    """An edit may have reached Discord before a timeout or a process crash.
    Only re-read a delayed board. Reuse the first confirmed opening when its
    link is already visible, so valid submissions survive a lost response.
    """
    tile = match.tiles[-1]
    if int(now) <= tile.available_at:
        return now
    try:
        board = await channel.fetch_message(match.message_id or match.channel_id)
    except discord.NotFound:
        return now

    def links_problem(component):
        if getattr(component, 'url', None) == tile.problem.url:
            return True
        if getattr(getattr(component, 'accessory', None), 'url', None) == tile.problem.url:
            return True
        return any(links_problem(child) for child in getattr(component, 'children', ()))

    if any(links_problem(part) for part in board.components):
        edited = getattr(board, 'edited_at', None)
        return min(now, edited.timestamp()) if edited else tile.available_at
    return now


def prepare_delivery(match, now):
    """Only mutate a fresh publishing copy. A failed edit leaves the original
    opening time in SQLite so retrying cannot accumulate compensation twice.
    """
    tile = match.tiles[-1]
    if match.context.pop('unpublished_problem') != tile.problem.key:
        raise BlitzError('The scheduled problem changed. Retry the board update.')
    start = tile.available_at
    if int(now) > start:
        # Count whole seconds spent waiting on Discord as non-playing time.
        opened = math.ceil(now)
        match.context.setdefault('pauses', []).append([start, opened])
        match.ends_at += opened - start
        tile.available_at = opened
        match.last_poll = None


def pause(match, now):
    if paused(match):
        raise BlitzError('The duel is already paused.')
    if match.state != 'active' or not match.starts_at <= now < match.ends_at:
        raise BlitzError('This duel is no longer active.')
    start = int(now)
    # An overdue break is already holding the clock. Include its delay
    # when shifting both the break and match deadlines on resume.
    if match.next_at is not None:
        start = min(start, match.next_at)
    # A resume rounds up to the next eligible submission second. A second
    # pause in that same second must not credit it again.
    if pauses := match.context.get('pauses'):
        start = max(start, pauses[-1][1])
    match.context['paused_at'] = start


def resume(match, now):
    if not paused(match):
        raise BlitzError('This duel is not paused.')
    start = match.context.pop('paused_at')
    end = max(start, math.ceil(now))
    match.context.setdefault('pauses', []).append([start, end])
    match.ends_at += end - start
    if match.next_at is not None:
        match.next_at += end - start
    match.last_poll = match.last_error = None
    return end


def excluded(match, stamp):
    return any(start <= stamp < end for start, end in match.context.get('pauses', ()))


def elapsed(match, start, end):
    end = min(end, match.context.get('paused_at', end))
    downtime = sum(max(0, min(end, b) - max(start, a)) for a, b in match.context.get('pauses', ()))
    return max(0, int(end - start - downtime))


def break_until(match, stamp):
    # A solve made just before a pause may only be judged after resume.
    deadline = stamp + match.blitz['pause']
    for start, end in match.context.get('pauses', ()):
        if stamp <= start < deadline:
            deadline += end - start
    return deadline
