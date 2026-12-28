"""Load bot extensions, checking optional UI requirements before import."""
import logging
from pathlib import Path

import discord


async def load_cogs(bot):
    skipped = set()
    for path in Path('tle', 'cogs').glob('*.py'):
        if path.stem.startswith('_'):
            continue
        # Blitz subclasses LayoutView at import time and uses Label in its modals.
        if path.stem == 'blitz' and not all(
                hasattr(discord.ui, name) for name in ('LayoutView', 'Label')):
            logging.warning(
                'Skipping Blitz: discord.py %s lacks the required UI components. '
                'Install discord.py >=2.6.4 in the bot environment and restart.',
                discord.__version__)
            skipped.add(path.stem)
            continue
        await bot.load_extension(f'tle.cogs.{path.stem}')
    return skipped
