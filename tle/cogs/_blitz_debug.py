"""Play both sides in an ephemeral, offline copy of the game rules."""
from typing import Literal, Optional

import discord
from discord import app_commands

from tle.blitz.model import BlitzError
from tle.blitz.rules import DIVISIONS
from tle.blitz.simulation.panel import (
    NO_PINGS,
    Panel,
    command_help,
    error_reply,
    key_of,
)
from tle.blitz.simulation.session import Session, settings
from tle.blitz.standings import deliver

from ._blitz_mode import StandaloneMixin, division_choices, division_token

Side = Literal['blue', 'red']


class Reopen(discord.ui.View):
    """Prefix invocations are public. A button opens the private state for its owner."""
    def __init__(self, sessions, key):
        super().__init__(timeout=900)
        self.sessions, self.key = sessions, key
        self.message = None

    async def on_timeout(self):
        if self.message:
            try:
                await self.message.edit(view=None)
            except discord.HTTPException:
                pass

    @discord.ui.button(label='Open private playtest', style=discord.ButtonStyle.primary)
    async def reopen(self, interaction, button):
        self.sessions.check(interaction.user)
        if key_of(interaction) != self.key:
            raise BlitzError(f'Use {self.sessions.command} start to open your own playtest.')
        row = self.sessions.get(self.key)
        await deliver(interaction.response.send_message, Panel(self.sessions, row), ephemeral=True)

    async def on_error(self, interaction, error, item):
        await error_reply(interaction, error)


class PlaytestActions:
    async def playtest_action(self, ctx, action, value=''):
        key = (ctx.guild.id, ctx.channel.id, ctx.author.id)
        sessions = self.playtests
        sessions.check(ctx.author)
        if action == 'start':
            row = Session(key, value)
        elif action == 'stop':
            sessions.close(key)
            await ctx.send('Playtest cleared.', ephemeral=ctx.interaction is not None)
            return
        else:
            row = sessions.get(key)
            if action in ('ac', 'wa', 'tle', 're', 'pending'):
                value = f'{action} {value or row.side}'
                action = 'run'
            row = row.edited(action, value)
        with sessions.publish(row):
            if ctx.interaction is not None:
                await deliver(ctx.send, Panel(sessions, row), ephemeral=True)
            else:
                launcher = Reopen(sessions, key)
                launcher.message = await ctx.send('Blitz simulation updated.', view=launcher, allowed_mentions=NO_PINGS)


class BlitzDebugMixin(PlaytestActions):
    @StandaloneMixin.blitz.group(name='debug', aliases=['playtest'], description='Private duel simulator for moderators.', case_insensitive=True)
    async def blitz_debug(self, ctx):
        await self.playtest_action(ctx, 'start', settings('blitz'))

    @blitz_debug.command(name='start', description='Start a simulation.')
    @division_choices(DIVISIONS)
    @app_commands.describe(division='Lineup', minutes='Duration')
    async def test_start(self, ctx, division: Optional[str] = None, minutes: Optional[int] = None):
        if division:
            division = division_token(division.lstrip('+'))
            if division not in DIVISIONS:
                raise BlitzError('Choose div1, div2, div3 or div4.')
        await self.playtest_action(ctx, 'start', settings('blitz', minutes=minutes, preset=division))

    @blitz_debug.command(name='ac', aliases=['solve'], description='Simulate AC.')
    @app_commands.describe(side='Player')
    async def test_ac(self, ctx, side: Optional[Side] = None):
        await self.playtest_action(ctx, 'ac', side)

    @blitz_debug.command(name='wa', description='Simulate WA.')
    @app_commands.describe(side='Player')
    async def test_wa(self, ctx, side: Optional[Side] = None):
        await self.playtest_action(ctx, 'wa', side)

    @blitz_debug.command(name='tle', description='Simulate TLE.')
    @app_commands.describe(side='Player')
    async def test_tle(self, ctx, side: Optional[Side] = None):
        await self.playtest_action(ctx, 'tle', side)

    @blitz_debug.command(name='re', description='Simulate RE.')
    @app_commands.describe(side='Player')
    async def test_re(self, ctx, side: Optional[Side] = None):
        await self.playtest_action(ctx, 're', side)

    @blitz_debug.command(name='pending', description='Submit for judging.')
    @app_commands.describe(side='Player')
    async def test_pending(self, ctx, side: Optional[Side] = None):
        await self.playtest_action(ctx, 'pending', side)

    @blitz_debug.command(name='test', description='Set the current test on a pending submission.')
    async def test_progress(self, ctx, number: int):
        await self.playtest_action(ctx, 'run', f'test {number}')

    @blitz_debug.command(name='resolve', description='Judge a pending submission.')
    @app_commands.describe(verdict='Result')
    async def test_resolve(self, ctx, verdict: Literal['ac', 'wa', 'tle', 're']):
        await self.playtest_action(ctx, 'run', 'resolve ' + verdict)

    @blitz_debug.command(name='time', aliases=['skip'], description='Skip time.')
    @app_commands.describe(amount='10s, 3m, next or end')
    async def test_time(self, ctx, amount: str = 'next'):
        await self.playtest_action(ctx, 'time', amount)

    @blitz_debug.command(name='run', description='Play a script.')
    @app_commands.describe(moves='Moves or RRBBRRB')
    async def test_run(self, ctx, *, moves: str):
        await self.playtest_action(ctx, 'run', moves)

    @blitz_debug.command(name='undo', description='Undo a move.')
    async def test_undo(self, ctx):
        await self.playtest_action(ctx, 'undo')

    @blitz_debug.command(name='reset', description='Restart the simulation.')
    async def test_reset(self, ctx):
        await self.playtest_action(ctx, 'reset')

    @blitz_debug.command(name='board', description='Reopen the simulation.')
    async def test_board(self, ctx):
        await self.playtest_action(ctx, 'board')

    @blitz_debug.command(name='stop', description='Clear the simulation.')
    async def test_stop(self, ctx):
        await self.playtest_action(ctx, 'stop')

    @blitz_debug.command(name='help', description='Playtest examples.')
    async def test_help(self, ctx):
        self.playtests.check(ctx.author)
        await self.private_reply(ctx, embed=command_help())
