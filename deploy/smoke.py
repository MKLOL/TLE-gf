"""Offline image preflight. Run with --network none and no production mounts."""
import asyncio
from contextlib import chdir, closing
from io import BytesIO
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def graphics():
    import cairo
    import gi
    gi.require_version('Pango', '1.0')
    gi.require_version('PangoCairo', '1.0')
    from gi.repository import PangoCairo
    from matplotlib import pyplot as plt
    import seaborn as sns

    surface = cairo.ImageSurface(cairo.FORMAT_ARGB32, 120, 40)
    context = cairo.Context(surface)
    layout = PangoCairo.create_layout(context)
    layout.set_text('Blitz', -1)
    PangoCairo.show_layout(context, layout)
    require(layout.get_pixel_size()[0] > 0, 'Pango could not render text')
    fig, axis = plt.subplots()
    try:
        sns.lineplot(x=[1, 2], y=[2, 3], ax=axis)
        fig.savefig(BytesIO(), format='png')
    finally:
        plt.close(fig)
    for binary in ('ffmpeg', 'ffprobe'):
        subprocess.run([binary, '-version'], stdout=subprocess.DEVNULL, check=True, timeout=10)


async def check_image():
    # Exercise the real entry point's imports before touching any TLE module.
    from tle import __main__ as app
    from tle.util import db, git_state

    revision = os.environ['TLE_RUNNING_REVISION']
    require(git_state.current_head() == revision and git_state.commit_is_deployed(revision, revision),
            'Image metadata does not match the requested revision')
    app.file_permissions.set_private_umask()
    for path in app.constants.ALL_DIRS:
        app.file_permissions.ensure_private_directory(path)
    graphics()
    with closing(db.UserDbConn(app.constants.USER_DB_FILE_PATH)), closing(db.CacheDbConn(app.constants.CACHE_DB_FILE_PATH)):
        intents = app.discord.Intents.default()
        intents.members = intents.message_content = True
        async with app.commands.Bot(command_prefix=';', intents=intents) as bot:
            bot.help_command = app.discord_common.TleHelp()
            bot.starting = True
            skipped = await app.load_cogs(bot)
            require(not skipped, f'Unavailable cogs: {sorted(skipped)}')
            for cog in ('Blitz', 'Meta', 'Complain', 'Logging', 'Minigames'):
                require(bot.get_cog(cog), f'Missing cog {cog}')
            for cmd in ('meta git', 'meta restart', 'meta kill', 'blitz'):
                require(bot.get_command(cmd), f'Missing command {cmd}')
            require(bot.tree.get_command('blitz'), 'Missing Blitz slash command')
            complaints = bot.get_cog('Complain').service
            require(complaints.running_head() == revision, 'Incorrect complaint release metadata')
            app.ComplaintHttpServer(bot, complaints).create_app()
            print(f'Offline smoke passed for {revision} with {len(bot.cogs)} cogs and discord.py {app.discord.__version__}')


if __name__ == '__main__':
    require(not os.environ.get('BOT_TOKEN'), 'Do not run smoke tests with a real bot environment')
    os.environ['LOGGING_COG_CHANNEL_ID'] = '1'
    with TemporaryDirectory() as tmp, chdir(tmp):
        # The loader discovers cogs relative to cwd. All DB and log paths
        # resolve under this temporary directory, never the live data.
        Path('tle').symlink_to(ROOT / 'tle', target_is_directory=True)
        asyncio.run(check_image())
