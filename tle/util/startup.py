"""The readiness boundary shared by the launcher and restart notifications."""
import asyncio
import logging
import os
from pathlib import Path

import aiohttp
import discord

from tle.util import codeforces_common as cf_common, git_state
from tle.util.restart_notice import finish_restart


async def initialize_bot(bot, nodb, complaint_http, complaints, skipped):
    logging.info('on_ready fired, starting initialization')
    # Discord's gateway is already connected here. A candidate has to pass
    # the remaining startup checks before it can claim a fix was deployed.
    bot.deployment_ready = False
    try:
        if 'TLE_RELEASE_FILE' in os.environ and not git_state.current_head():
            raise RuntimeError('Missing or mismatched image release metadata')
        await cf_common.initialize(nodb)
        if not nodb:
            await complaint_http.start()
        try:
            synced = await bot.tree.sync()
            logging.info('Synced %d slash commands globally', len(synced))
        except discord.app_commands.CommandSyncFailure:
            # Invalid command definitions are a deployment error.
            raise
        except (discord.HTTPException, aiohttp.ClientError, OSError, asyncio.TimeoutError):
            logging.exception('Could not reach Discord to sync slash commands')
        if not nodb:
            complaints.start()
        if os.getenv('TLE_READY_FILE'):
            Path(os.environ['TLE_READY_FILE']).touch()
    except Exception:
        # Raising from a Discord event alone leaves a half-started bot running.
        logging.exception('Bot initialization failed')
        await bot.close()
        raise
    bot.deployment_ready = True
    logging.info('Initialization complete, bot is ready')
    if not nodb:
        await finish_restart(bot, cf_common.user_db, degraded='blitz' in skipped)
    bot.starting = False
