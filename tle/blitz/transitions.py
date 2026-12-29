"""Deadline-driven transitions. SQLite is authoritative if a task disappears."""
import asyncio
import time

from tle.blitz.model import BlitzError

from . import judge, timing


def transition(match):
    if match.mode != 'blitz' or match.demo or match.state != 'active':
        return None
    if timing.paused(match) and match.context.get('reroll'):
        return ('reroll', match.context['paused_at'] + 3, match.context['reroll'])
    if judge.waiting(match):
        return ('break', match.next_at, len(match.events))
    return None


def schedule(cog, match):
    """Re-arm from saved deadlines after edits, pause/resume and restart."""
    key = transition(match)
    old = cog._transitions.get(match.id)
    if old:
        if old[0] == key:
            return
        cog._transitions.pop(match.id)
        if old[1] is not asyncio.current_task():
            old[1].cancel()
    if key:
        cog._transitions[match.id] = (key, asyncio.create_task(run(cog, match, key)))


async def wait_until(deadline):
    # Recheck wall time after sleep (including if the host suspended).
    while (remaining := deadline - time.time()) > 0:
        await asyncio.sleep(min(remaining, 5))


async def run(cog, saved, key):
    service = cog.service
    lock = service.lock(saved.guild_id, saved.channel_id)
    kind, deadline, _ = key
    try:
        if kind == 'reroll':
            await wait_until(deadline)
            async with lock:
                match = cog.store.get(saved.id)
                if not match or transition(match) != key or not await service.poll(match):
                    return
        else:
            # Use the final seconds of the break for the two paced CF reads.
            # Keep the lock free so a moderator can pause or a player can resign.
            await wait_until(deadline - 5)
            async with lock:
                match = cog.store.get(saved.id)
                if not match or transition(match) != key or match.last_error:
                    return
                service.checking_breaks[saved.id] = asyncio.current_task()
            try:
                submissions = await asyncio.wait_for(service.submissions(match), timeout=30)
                await wait_until(deadline)
                async with lock:
                    match = cog.store.get(saved.id)
                    if not match or transition(match) != key:
                        return
                    judge.filter_reserve(match, submissions)
                    if not judge.open_after_break(match, time.time()):
                        return
                    cog.store.save(match)
            finally:
                # A moderator may have started a new check before the old
                # request finished cancelling. Only release our own check.
                if service.checking_breaks.get(saved.id) is asyncio.current_task():
                    service.checking_breaks.pop(saved.id)
        await cog.publish_pending(match)
    except (BlitzError, asyncio.TimeoutError):
        # No partial history is committed. The regular poller does the full
        # check at the deadline, including after a failed early fetch.
        cog.logger.warning('Blitz %s check failed for %s. Judge will retry.', kind, saved.id)
    except Exception:
        cog.logger.exception('Blitz %s interrupted for %s. Judge will retry.', kind, saved.id)
    finally:
        current = cog._transitions.get(saved.id)
        if current and current[1] is asyncio.current_task():
            cog._transitions.pop(saved.id)
