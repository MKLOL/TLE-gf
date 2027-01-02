"""The standalone Blitz command group, independent of tournament setup."""
import re
import time
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands
from discord.ext.commands.view import StringView

from tle.blitz import clock_controls, display, duels, judge, rules, rulings, tables
from tle.blitz.accounts import is_moderator
from tle.blitz.board import BlitzBoard, skip_problem
from tle.blitz.competition_views import (
    ResignConfirm,
    announce_saved,
    confirm_saved,
    resign_embed,
)
from tle.blitz.duel_controls import moderate, request_reroll
from tle.blitz.history import send_history
from tle.blitz.model import BlitzError
from tle.blitz.review import DuelReview
from tle.blitz.season import DIVISIONS, division_label
from tle.blitz.setup import BlitzDraft, BlitzSetup, PracticeDraft
from tle.blitz.standings import deliver
from tle.cogs._duel_helpers import duel_rating_graph
from tle.util.plot_safety import plot_request

DUEL_CONTROLS = {
    'skip_break': ('', 'Open the next problem early'),
    'pause': ('', 'Pause the duel immediately'),
    'resume': ('', 'Resume a paused duel'),
    'cancel': ('', 'End the duel without a winner or Elo changes'),
    **clock_controls.CONTROLS,
    'reroll': ('', 'Replace the open problem and refund its time'),
    **rulings.CONTROLS,
}


def division_choices(keys=DIVISIONS):
    return app_commands.choices(division=[
        app_commands.Choice(name=division_label(key), value=key) for key in keys])


def division_token(word):
    value = word.upper()
    if value.startswith('DIV'):
        value = 'D' + value[3:]
    if value.isdecimal():
        value = 'D' + value
    return value if value in DIVISIONS else None


async def duel_opponent(ctx, accounts, word):
    """Resolve explicit mentions and IDs first. Never guess between two players."""
    guild = ctx.guild
    if re.fullmatch(r'(?:<@!?[0-9]+>|[0-9]{15,20})', word):
        return await commands.MemberConverter().convert(ctx, word)
    uid = accounts.public_owner(guild.id, word)
    named = guild.get_member_named(word)
    if named is not None:
        if (uid is not None and uid != named.id) or any(
                other.id != named.id and word in (other.name, other.global_name, other.nick)
                for other in getattr(guild, 'members', ())):
            raise commands.BadArgument('That name matches multiple players. Use a Discord mention.')
        return named
    if uid is not None:
        member = guild.get_member(uid)
        if member is not None:
            return member
        word = str(uid)
    if not getattr(guild, 'chunked', True):
        return await commands.MemberConverter().convert(ctx, word)
    raise commands.BadArgument('Unknown opponent. Use a Discord mention or a linked Codeforces handle.')


def human_ids(*members):
    chosen = [member for member in members if member is not None]
    if any(getattr(member, 'bot', False) for member in chosen):
        raise BlitzError('Players must be human server members.')
    ids = [member.id for member in chosen]
    if len(ids) != len(set(ids)):
        raise BlitzError('Each player can appear only once.')
    return ids


class BlitzCommand(commands.HybridCommand):
    """Allow flags on either side of a player name in prefix commands."""
    async def invoke(self, ctx):
        # Keep /blitz duel as a player challenge. The prefix form also accepts
        # moderator actions, routed through the same checks as /blitz mod.
        if self.name == 'duel' and not ctx.interaction:
            words = ctx.view.buffer[ctx.view.index:].split(maxsplit=1)
            if words and words[0].casefold() == 'history':
                ctx.view.skip_ws()
                ctx.view.get_word()
                return await self.cog.blitz_history.invoke(ctx)
            if words and words[0].casefold() in DUEL_CONTROLS:
                return await self.cog.blitz_mod.invoke(ctx)
        await super().invoke(ctx)

    async def _parse_arguments(self, ctx):
        if ctx.interaction:
            return await super()._parse_arguments(ctx)
        words = StringView(ctx.view.read_rest())
        if self.name == 'history':
            words.skip_ws()
            member = None
            if not words.eof:
                member = await duel_opponent(ctx, self.cog.service.accounts, words.get_quoted_word())
                words.skip_ws()
                if not words.eof:
                    raise commands.TooManyArguments('Choose one player for Blitz history.')
            ctx.args, ctx.kwargs = [self.cog, ctx], dict(member=member)
            return
        opponent, division = None, None
        custom = unrated = False
        while not words.eof:
            words.skip_ws()
            if words.eof:
                break
            word = words.get_quoted_word()
            if self.name in ('duel', 'practice') and word.casefold() == '+custom' and not custom:
                custom = True
            elif self.name == 'duel' and word.casefold() == '+unrated' and not unrated:
                unrated = True
            elif self.name == 'practice':
                key = division_token(word.lstrip('+'))
                if division or key not in rules.DIVISIONS:
                    raise commands.BadArgument('Choose one division from `div1` to `div4`. Add `+custom` to edit it.')
                division = key
            elif word.casefold().startswith('+d'):
                key = division_token(word[1:])
                if division or key not in rules.DIVISIONS:
                    raise commands.BadArgument('Choose one division from `+div1` to `+div4`.')
                division = key
            elif word.startswith('+') or opponent is not None:
                raise commands.BadArgument('Use `;blitz duel @player` with optional `+unrated`, `+div[1–4]` or `+custom`.')
            else:
                opponent = await duel_opponent(ctx, self.cog.service.accounts, word)
        if self.name == 'practice':
            ctx.args, ctx.kwargs = [self.cog, ctx], dict(division=division, custom=custom)
            return
        ctx.args, ctx.kwargs = [self.cog, ctx], dict(opponent=opponent, division=division)
        if self.name == 'duel':
            ctx.kwargs.update(custom=custom, unrated=unrated)


def blitz_command(group, **options):
    def register(callback):
        cmd = BlitzCommand(callback, parent=group, **options)
        group.add_command(cmd)
        return cmd
    return register


class StandaloneMixin:
    @commands.hybrid_group(invoke_without_command=True, case_insensitive=True, name='blitz',
                           description='Race on Codeforces problems.', extras={'rich_help': duels.rich_help})
    @commands.guild_only()
    async def blitz(self, ctx):
        await self.private_reply(ctx, embed=duels.help_card(staff=is_moderator(ctx.author)))

    @blitz.command(name='help', description='Show the main Blitz commands.')
    async def short_help(self, ctx):
        await self.blitz.callback(self, ctx)

    @blitz_command(blitz, name='duel', aliases=['challenge'], usage='[@player] [+unrated] [+div1–+div4] [+custom]',
                  description='Challenge a player. Choosing a division or custom settings makes the duel unrated.')
    @division_choices(rules.DIVISIONS)
    @app_commands.describe(opponent='Member to challenge',
                           custom='Edit duration, breaks, ratings and points for an unrated duel.',
                           division='Pick a division for an unrated duel.',
                           unrated='Play without changing Blitz Elo. The default lineup uses average CF rating.')
    async def duel(self, ctx, opponent: Optional[discord.Member] = None, custom: bool = False,
                   division: Optional[str] = None, unrated: bool = False):
        ids = human_ids(ctx.author, opponent)
        if custom:
            return await self.custom.callback(self, ctx, opponent, division)
        if not opponent and not (unrated or division):
            return await self.blitz.callback(self, ctx)
        await DuelReview.open(self, ctx, ids, division, unrated=unrated)

    @blitz.command(name='mod', ignore_extra=False, description='Manage a live Blitz duel in its thread. Moderators only.')
    @app_commands.choices(action=[app_commands.Choice(name=name, value=name) for name in DUEL_CONTROLS])
    @app_commands.describe(problem='Current or earlier problem letter', player='Award to a handle, blue or red',
                           time='Time to add, or elapsed time to rewind to (5m, 30s, or 12:30)')
    async def blitz_mod(self, ctx, action: str = 'help', problem: str = '', player: str = '', time: str = ''):
        if not is_moderator(ctx.author):
            raise BlitzError('Only an Admin or Moderator can use these controls in the duel thread.')
        action = action.casefold()
        if action in ('add_time', 'rewind'):
            # Prefix commands take the time immediately after the action.
            # Slash commands have a dedicated time field.
            value = time if ctx.interaction else problem
            if player or (problem if ctx.interaction else time) or not value:
                raise BlitzError(f'Use `;blitz duel {action} {DUEL_CONTROLS[action][0]}` or the slash time field.')
            return await moderate(self, ctx, action, value=value)
        if time or (action not in rulings.CONTROLS and (problem or player)):
            raise commands.TooManyArguments('This action takes no problem or player.')
        if action == 'help':
            lines = [f'`;blitz duel {name}{(" " + args) if args else ""}` {detail}'
                     for name, (args, detail) in DUEL_CONTROLS.items()]
            card = discord.Embed(title='Blitz moderation', description='\n'.join(lines), color=rules.ACCENT)
            card.set_footer(text='Live duel threads only. Time accepts 5m, 30s or MM:SS. Award and void close the problem.')
            return await self.private_reply(ctx, embed=card)
        await moderate(self, ctx, action, problem, player)

    @blitz_command(blitz, name='custom', aliases=['+custom'], description='Set duration, breaks, ratings and points for an unrated duel.')
    @division_choices(rules.DIVISIONS)
    async def custom(self, ctx, opponent: Optional[discord.Member] = None, division: Optional[str] = None):
        human_ids(ctx.author, opponent)
        channel = ctx.channel.id
        duels.check_channel(ctx.guild.id, channel)
        draft = BlitzDraft(self, ctx.guild.id, channel, ctx.author.id,
                           opponent=opponent.id if opponent else None, division=division)
        await self.open_editor(ctx, draft)

    async def open_editor(self, ctx, draft):
        if ctx.interaction:
            return await deliver(ctx.send, BlitzSetup(draft), ephemeral=True)
        launcher = Launcher(draft)
        launcher.message = await ctx.send(view=launcher, allowed_mentions=discord.AllowedMentions.none())

    @blitz_command(blitz, name='practice', aliases=['solo'], usage='[div1–div4] [+custom]',
                   description='Play solo for 40 minutes by default or customize the run.')
    @division_choices(rules.DIVISIONS)
    @app_commands.describe(division='Defaults to your current CF rating.', custom='Edit duration, breaks, ratings and points.')
    async def practice(self, ctx, division: Optional[str] = None, custom: bool = False):
        ids = human_ids(ctx.author)
        if custom:
            channel = ctx.channel.id
            duels.check_channel(ctx.guild.id, channel)
            if ctx.interaction:
                await ctx.defer(ephemeral=True)
            draft = await PracticeDraft.open(self, ctx.guild.id, channel, ctx.author.id, division)
            return await self.open_editor(ctx, draft)
        await ctx.defer(ephemeral=True)
        message = await duels.start_practice(self, ctx.guild.id, ctx.channel.id, ids, division)
        if ctx.interaction:
            await ctx.send(f'[Open Blitz]({message.jump_url})', ephemeral=True)

    async def invitation(self, ctx, code, *, accept, outgoing=False):
        human_ids(ctx.author)
        gid = ctx.guild.id
        await ctx.defer(ephemeral=True)
        async with self.competitions.lock(gid):
            if accept:
                duels.check_channel(gid, ctx.channel.id)
            if not code:
                pending = [d for d in self.store.competitions(guild_id=gid, kind='challenge',
                           states=('invited',), limit=-1) if d['ladder'] == 'blitz' and d['expires_at'] > time.time()]
                outgoing = outgoing or ctx.invoked_with == 'withdraw'
                choices = [d['id'] for d in pending if (not accept or d['channel_id'] == ctx.channel.id)
                           and ctx.author.id in d['entries'][0 if outgoing else 1]['users']]
                if not choices:
                    raise BlitzError('No matching challenge. To join an open seat, click Accept on its invitation.')
                if len(choices) > 1:
                    raise BlitzError('Several challenges are open. Click the invitation or enter its ID.')
                code = choices[0]
            invitation = self.competitions.get(gid, code, 'challenge')
            if outgoing and invitation['host_id'] != ctx.author.id:
                raise BlitzError('You can only withdraw your own challenge.')
            if invitation['ladder'] != 'blitz':
                raise BlitzError('Choose a Blitz invitation.')
            if accept:
                if (invitation['state'] != 'invited' or invitation['expires_at'] <= time.time()
                        or ctx.author.id == invitation['host_id']
                        or invitation['entries'][1]['users'] and ctx.author.id not in invitation['entries'][1]['users']):
                    raise BlitzError('There is no open challenge for you with that ID.')
                duels.check_channel(gid, invitation['channel_id'])
                message = await self.competition_runtime.announce(invitation)
                return await ctx.send(f'[Open invitation]({message.jump_url}) and press **Accept** to start.',
                                      ephemeral=ctx.interaction is not None)
            doc = self.competitions.decline(gid, code, ctx.author.id, manager=is_moderator(ctx.author))
            message, pending = await announce_saved(self, doc)
        if ctx.interaction or pending:
            reply = f'[Open challenge]({message.jump_url})' if message else 'Challenge closed.'
            await confirm_saved(ctx.send, reply + pending, ephemeral=ctx.interaction is not None)

    @blitz.command(name='accept', description='Find a challenge and confirm with the Accept button.')
    async def accept(self, ctx, code: Optional[str] = None):
        await self.invitation(ctx, code, accept=True)

    @blitz.command(name='decline', description='Decline a Blitz challenge.')
    async def decline(self, ctx, code: Optional[str] = None):
        await self.invitation(ctx, code, accept=False)

    @blitz.command(name='withdraw', description='Withdraw your Blitz challenge.')
    async def withdraw(self, ctx, code: Optional[str] = None):
        await self.invitation(ctx, code, accept=False, outgoing=True)

    def game_here(self, ctx):
        gid, channel, uid = ctx.guild.id, ctx.channel.id, ctx.author.id

        def mine(m):
            return m.guild_id == gid and m.mode == 'blitz' and m.context.get('board_channel') == channel and any(
                p.user_id == uid for t in m.teams.values() for p in t.players)

        match = self.store.latest(gid, channel) or next((m for m in self.store.live() if mine(m)), None)
        match = match or next((m for m in self.store.recent() if mine(m)), None)
        if not match or match.mode != 'blitz':
            raise BlitzError('Open the game thread or start with `;blitz duel @player`.')
        return match

    @blitz.command(name='board', description='Show the current Blitz board.')
    async def board(self, ctx):
        match = self.game_here(ctx)
        if match.context.get('unpublished_problem'):
            await self.publish_pending(match)
            match = self.store.get(match.id)
        view = BlitzBoard(self, match, snapshot=True)
        view.snapshot_message = await deliver(ctx.send, view, ephemeral=ctx.interaction is not None)

    @blitz.command(name='reroll', description='Replace the problem at the same rating. Duels require both players.')
    async def reroll(self, ctx):
        await self.change_problem(ctx, skip=False)

    @blitz.command(name='skip', description='Skip a solo problem for zero points. In a duel, request a reroll.')
    async def skip(self, ctx):
        await self.change_problem(ctx, skip=True)

    async def change_problem(self, ctx, *, skip):
        match = self.game_here(ctx)
        # A history fetch can hold the match lock for the entire setup.
        # Never queue a command against a first problem nobody has seen yet.
        if match.state == 'scheduled':
            if match.last_error:
                raise BlitzError(f'Problem A isn’t open yet. {match.last_error}')
            if match.context.get('duel_countdown') == 'sent' and match.scheduled_at > time.time():
                raise BlitzError(f'Problem A opens <t:{int(match.scheduled_at)}:R>.')
            raise BlitzError('Still preparing the match. Wait for problem A to open.')
        await ctx.defer(ephemeral=True)
        if skip and match.context.get('kind') == 'practice':
            await skip_problem(self, match, ctx.author.id, len(match.events))
            note = 'Problem skipped.'
        else:
            # Keep the old duel command working for players using ;blitz skip.
            tile = judge.current(match)
            note = await request_reroll(self, match, ctx.author.id, tile.problem.key if tile else None)
        if ctx.interaction:
            await ctx.send(note, ephemeral=True)

    @blitz.command(name='resign', aliases=['giveup'], description='Confirm a loss or end solo practice.')
    async def resign(self, ctx):
        match = self.game_here(ctx)
        if not display.playing(match) or not any(
                p.user_id == ctx.author.id for t in match.teams.values() for p in t.players):
            raise BlitzError('Only a player in an active game can resign.')
        solo = match.context.get('kind') == 'practice'
        view = ResignConfirm(self, match.id, ctx.author.id, solo=solo)
        view.message = await self.private_reply(ctx, embed=resign_embed(match.context['rated'], 'Blitz', solo=solo),
                                                view=view)

    @blitz.command(name='stats', aliases=['profile'], description='See win rate and average solve time by position.')
    async def stats(self, ctx, member: Optional[discord.Member] = None):
        await self.private_reply(ctx, embed=duels.stats_card(self.store, ctx.guild.id, member or ctx.author))

    @blitz_command(blitz, name='history', usage='[@player]', description='View rated, unrated and solo Blitz boards.')
    async def blitz_history(self, ctx, member: Optional[discord.Member] = None):
        await send_history(ctx, self.store, member or ctx.author)

    @blitz.command(name='rating', description='Plot Blitz Elo for up to five players.',
                   usage='[player] ...', ignore_extra=False)
    @plot_request
    async def rating(self, ctx, member: Optional[discord.Member] = None,
                     member2: Optional[discord.Member] = None, member3: Optional[discord.Member] = None,
                     member4: Optional[discord.Member] = None, member5: Optional[discord.Member] = None):
        players = [p for p in (member, member2, member3, member4, member5) if p] or [ctx.author]
        names = {p.id: p.display_name for p in players}
        if ctx.interaction:
            await ctx.defer(ephemeral=True)
        history = self.store.rating_history(ctx.guild.id, names)
        if not history:
            if len(names) > 1:
                raise BlitzError('These players have no rated Blitz duels yet.')
            return await self.private_reply(ctx, embed=duels.stats_card(self.store, ctx.guild.id, players[0]))
        embed, image = duel_rating_graph(history, names, ctx.author, 'Blitz rating graph')
        try:
            await ctx.send(embed=embed, file=image, ephemeral=ctx.interaction is not None)
        finally:
            image.close()

    @blitz.command(name='leaderboard', aliases=['ranklist', 'top'], description='See this server’s Blitz ladder.')
    async def leaderboard(self, ctx, page: int = 1):
        rows = self.store.leaderboard(ctx.guild.id, 'blitz', page)
        card = discord.Embed(title='Blitz leaderboard', color=rules.ACCENT)
        card.description = '\n'.join(f'**{i}.** <@{uid}>   **{rating}** ({games} game{"s" if games != 1 else ""})'
            for i, (uid, rating, games, *_) in enumerate(rows, 1 + 20 * (page - 1)))
        if not rows:
            card.description = ('No rated games yet. Finish a rated duel to appear here.'
                                if page == 1 else 'No rated games on this page yet.')
        own = self.store.rating(ctx.guild.id, ctx.author.id, 'blitz')
        page_label = f' (page {page})' if page > 1 or len(rows) == 20 else ''
        card.set_footer(text=f'Your Blitz Elo {own["rating"]}{page_label}')
        await self.private_reply(ctx, embed=card)

    @blitz.command(name='rules', description='See scoring and how difficulty is chosen.')
    async def rules_card(self, ctx):
        embed = tables.TableEmbed(title='Blitz rules', color=rules.ACCENT, description=(
            'First accepted submission wins the problem. Misses cost nothing. '
            'Same-second ties go to the lower submission ID. Most points wins. Equal scores draw.\n\n'
            '**Rated duels** last 40 minutes including 60-second breaks.\n'
            'When the bot confirms an AC, the clock resets to the time left at submission. '
            'The break starts then.\n'
            'The average CF rating sets the division. Unrated accounts count as 800.\n\n'
            'Problems come from contests through 2025.\n'
            '**Reroll** replaces the problem at the same rating and points and refunds its time. '
            'In a duel both players must agree.\n'
            '**Skip** in solo practice moves on for zero points.'))
        embed.attach(tables.divisions())
        embed.set_footer(text='Practice, +unrated, +div and +custom duels leave Elo unchanged.')
        await self.private_reply(ctx, embed=embed)


class Launcher(discord.ui.View):
    """Prefix commands are public. Open the actual controls privately on click."""
    def __init__(self, draft):
        super().__init__(timeout=900)
        self.draft = draft
        self.message = None
        if draft.kind == 'practice':
            self.launch.label = 'Customize practice'

    async def on_timeout(self):
        if self.message:
            kind = 'practice' if self.draft.kind == 'practice' else 'duel'
            try:
                await self.message.edit(content=f'Blitz {kind} setup closed.', view=None)
            except discord.HTTPException:
                pass

    @discord.ui.button(label='Customize duel', style=discord.ButtonStyle.primary)
    async def launch(self, interaction, button):
        d = self.draft
        d.check(interaction)
        await deliver(interaction.response.send_message, BlitzSetup(d), ephemeral=True)

    async def on_error(self, interaction, error, item):
        await self.draft.error(interaction, error)
