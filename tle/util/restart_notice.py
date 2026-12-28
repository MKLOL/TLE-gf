"""Keep the requesting channel informed during a bot restart."""
import asyncio
import datetime
import logging
import os
import re

import discord

from tle import constants

logger = logging.getLogger(__name__)
_KEY = 'restart_message'
_SHA = re.compile('[0-9a-fA-F]{40}')


def _link(sha):
    return f'[`{sha[:10]}`](https://github.com/MKLOL/TLE-gf/commit/{sha})'


def _alert_text(failed, running, degraded):
    lines = []
    if failed:
        # Report what failed to start, not a guess about which commit caused it.
        lines.append('TLE recovered after a failed restart.')
        # Keep the failed revision nearest the working one even in long histories.
        if len(failed) > 12:
            links = [_link(sha) for sha in failed[:11]]
            links.extend([f'… {len(failed) - 12} more …', _link(failed[-1])])
        else:
            links = [_link(sha) for sha in failed]
        lines.append('Failed to start (newest first) — ' + ', '.join(links))
    if _SHA.fullmatch(running):
        lines.append(f'Now running {_link(running)}.')
    if degraded:
        lines.append('Blitz is disabled. Install discord.py 2.6.4 or later in the bot environment and restart.')
    if failed:
        lines.append('Please check the failed revisions and startup logs.')
    return '\n'.join(lines)


async def _retry(call, *args, timeout, **kwargs):
    """Retry one transient Discord failure within the overall notification deadline."""
    for attempt in range(2):
        try:
            return await asyncio.wait_for(call(*args, **kwargs), timeout=timeout)
        except (discord.Forbidden, discord.NotFound):
            raise
        except (discord.HTTPException, OSError, asyncio.TimeoutError) as exc:
            if attempt or getattr(exc, 'status', 500) < 500:
                raise
            await asyncio.sleep(1)


async def _send_alert(channel, message_id, text):
    guild = channel.guild
    role = next((r for r in guild.roles if r.name == constants.TLE_ADMIN and r.id != guild.id), None)
    if role is None:
        logger.warning('Admin role %r missing. Sending restart alert without a mention.', constants.TLE_ADMIN)
    mentions = discord.AllowedMentions(
        everyone=False, users=False, roles=[role] if role else False, replied_user=False)
    content = f'{role.mention} {text}' if role else text
    # Discord enforces the same nonce across a retry after an ambiguous timeout.
    await _retry(channel.send, content=content, allowed_mentions=mentions,
                 nonce=f'rst-{message_id}', timeout=8)


async def report_preparation_failure(channel, message, stage, revision):
    """Notify the requesting channel without exposing arbitrary build output."""
    reason = {
        'fetch': 'Could not update the Git checkout.',
        'build': 'The image build failed.',
        'test': 'The new image failed its startup checks.',
        'timeout': 'The update timed out after 12 minutes.',
        'control': 'Could not confirm the update with the supervisor.',
    }.get(stage, 'Could not prepare the update.')
    text = f'{reason} The current bot is still running.'
    if _SHA.fullmatch(revision):
        text += f' Please check {_link(revision)} and the deployment logs.'
    try:
        await _send_alert(channel, message.id, text)
    except Exception:
        logger.exception('Could not send update failure alert in channel %s', channel.id)
    try:
        await asyncio.wait_for(message.edit(content=text, allowed_mentions=discord.AllowedMentions.none()),
                               timeout=6)
    except Exception:
        logger.exception('Could not edit restart message in channel %s', channel.id)


async def _append_status(message, status):
    now = datetime.datetime.now().strftime('%H:%M:%S')
    await message.edit(content=f'{message.content}\n`{now}`: {status}',
                       allowed_mentions=discord.AllowedMentions.none())


async def report_restarting(message):
    """Wait for the status edit before exiting, even when the build was cached."""
    try:
        await asyncio.wait_for(_append_status(message, 'Restarting now...'), timeout=6)
    except Exception:
        # A deleted status message or a Discord outage must not block a ready build.
        logger.exception('Could not update restart message %s before shutdown', message.id)


async def _report(bot, channel_id, message_id, degraded):
    channel = bot.get_channel(channel_id)
    if channel is None:
        channel = await _retry(bot.fetch_channel, channel_id, timeout=4)
    failed = [sha for sha in os.getenv('TLE_FAILED_REVISIONS', '').split(',') if _SHA.fullmatch(sha)]
    running = os.getenv('TLE_RUNNING_REVISION', '')
    status = 'Restart complete.'
    if failed or degraded:
        status = 'Recovered on an earlier revision.' if failed else status
        if degraded:
            status += ' Blitz is disabled.'
        # Edits don't notify roles. Send separately even if the original was deleted.
        try:
            await _send_alert(channel, message_id, _alert_text(failed, running, degraded))
        except Exception:
            logger.exception('Could not send restart alert in channel %s', channel_id)
    msg = await channel.fetch_message(message_id)
    await _append_status(msg, status)


async def finish_restart(bot, db, *, degraded=False):
    """A failed notification must never turn a healthy startup into another rollback."""
    try:
        request = db.kvs_get(_KEY)
        if request is None:
            return
        # Claim this request synchronously so a reconnect cannot ping twice, and
        # never clear a newer request that arrives while Discord is responding.
        db.kvs_delete(_KEY)
        channel_id, message_id = map(int, request.split(':'))
        await asyncio.wait_for(_report(bot, channel_id, message_id, degraded), timeout=30)
    except Exception:
        logger.exception('Could not finish the restart notification')
