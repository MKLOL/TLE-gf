"""Player and staff actions on the shared Blitz board."""
import math
import time

import discord

from tle.blitz.accounts import is_moderator
from tle.blitz.model import LIVE_STATES, BlitzError

from . import clock_controls, display, judge, rules, rulings, timing


def change_clock(match, action, *, staff):
    if action == 'pause':
        timing.pause(match, time.time())
        if not staff:
            match.context['player_pause'] = True
        status = 'Duel paused by a moderator.' if staff else 'Duel paused.'
        return status + ' Submissions during the pause won’t count.'
    timing.resume(match, time.time())
    match.context.pop('player_pause', None)
    return 'Duel resumed by a moderator.' if staff else 'Duel resumed.'


def check_clock(match):
    if timing.delivering(match):
        raise BlitzError('The clock is held until the board updates.')
    if match.context.get('reroll'):
        raise BlitzError('The clock resumes automatically after the problem check.')


def begin_reroll(match):
    tile = judge.current(match)
    if not tile or not display.playing(match):
        raise BlitzError('There is no open problem to replace.')
    timing.pause(match, time.time())
    match.context['reroll'] = tile.problem.key


def apply_control(match, action):
    if match.state != 'active':
        raise BlitzError('This duel is not active.')
    check_clock(match)
    if action in ('pause', 'resume'):
        return change_clock(match, action, staff=True)
    if timing.paused(match):
        raise BlitzError('Resume the duel first.')
    if action == 'reroll':
        begin_reroll(match)
        return f'A moderator requested a new **{rules.LETTERS[len(match.events)]}**. Clock paused.'
    if action == 'skip_break':
        now = math.ceil(time.time())
        if not judge.waiting(match) or now >= match.next_at:
            raise BlitzError('There is no break to skip.')
        # Keep the normal preflight, recovery and visible-board checks. Only
        # shorten this break. The next solve gets the configured duration.
        match.next_at = now
        match.last_error = match.last_poll = None
        return f'A moderator skipped the break. Opening **{rules.LETTERS[len(match.events)]}**…'
    raise BlitzError('Unknown control. Use `;blitz mod help`.')


async def moderate(cog, ctx, action, problem='', player='', *, value=''):
    guild, channel = ctx.guild.id, ctx.channel
    parent_id = getattr(channel, 'parent_id', None)
    if not parent_id:
        raise BlitzError('Run this command in the active Blitz duel thread.')
    await ctx.defer(ephemeral=True)
    # Never infer a duel from the parent channel or the moderator's own games.
    async with cog.service.lock(guild, channel.id):
        match = cog.store.latest(guild, channel.id)
        if not display.duel_users(match) or match.context.get('board_channel') != parent_id:
            raise BlitzError('Run this command in the active Blitz duel thread.')
        if action == 'cancel':
            from .competition_views import CancelDuel
            if match.state not in LIVE_STATES:
                raise BlitzError('This duel has already ended.')
            prompt = CancelDuel(cog, match, ctx.author.id)
        elif action in clock_controls.CONTROLS:
            if action != 'clock':
                check_clock(match)
            note = clock_controls.control(match, action, value, ctx.author.id, time.time())
            if action != 'clock':
                cog.store.save(match, feed=[note])
        elif action in rulings.CONTROLS:
            if match.state != 'active':
                raise BlitzError('This duel is not active.')
            check_clock(match)
            note = rulings.rule(match, action, problem, player, ctx.author.id, time.time())
            cog.store.save(match, feed=[note, *display.score_feed(match)])
        else:
            note = apply_control(match, action)
            cog.store.save(match, feed=[note])
    if action == 'cancel':
        prompt.message = await ctx.send('Permanently cancel this Blitz duel? No winner or Elo change.',
                                        view=prompt, ephemeral=ctx.interaction is not None)
        return
    if action == 'clock':
        return await ctx.send(note, ephemeral=ctx.interaction is not None)
    if match.state == 'finished':
        async with cog.competitions.lock(guild):
            cog.competitions.settle(cog.store.get(match.id))
    await cog.publish_pending(match)
    if ctx.interaction:
        await ctx.send(note, ephemeral=True)


async def toggle_pause(cog, saved, interaction, action):
    staff = is_moderator(interaction.user)
    uid = interaction.user.id
    if not staff and uid not in display.duel_users(saved):
        raise BlitzError('Only the two players, an Admin or a Moderator can control the clock.')
    await interaction.response.defer(ephemeral=not staff, thinking=not staff)
    async with cog.service.lock(saved.guild_id, saved.channel_id):
        match = cog.store.get(saved.id)
        if not display.duel_users(match) or match.guild_id != interaction.guild_id:
            raise BlitzError('This duel is unavailable.')
        if staff:
            note = apply_control(match, action)
            cog.store.save(match, feed=[note])
            changed = True
        else:
            check_clock(match)
            if action == 'resume' and timing.paused(match) and not match.context.get('player_pause'):
                raise BlitzError('Only an Admin or Moderator can lift a moderator pause.')
            changed = await request_vote(cog, match, uid, action)
    if changed:
        await cog.publish_pending(match)
    if not staff:
        status = 'agreed' if changed else 'requested'
        await interaction.followup.send(f'{action.title()} {status} in <#{match.channel_id}>.', ephemeral=True)


async def request_reroll(cog, saved, uid, key):
    async with cog.service.lock(saved.guild_id, saved.channel_id):
        match = cog.store.get(saved.id)
        if not match or match.guild_id != saved.guild_id:
            raise BlitzError('This match is no longer available.')
        if match.context.get('kind') != 'practice':
            await request_vote(cog, match, uid, 'reroll', key)
            return f'Reroll requested in <#{match.channel_id}>.'
        if match.host_id != uid:
            raise BlitzError('Only the person practicing can reroll this problem.')
        tile = judge.current(match)
        if not tile or tile.problem.key != key:
            raise BlitzError('That problem is no longer open. Check the current board.')
        begin_reroll(match)
        cog.store.save(match)
    await cog.publish_pending(match)
    return f'Finding a new **{rules.LETTERS[len(match.events)]}**…'


async def request_vote(cog, match, uid, action, key=None):
    """Called under the match lock. Two matching clock clicks also count as agreement."""
    users = display.duel_users(match)
    if uid not in users:
        raise BlitzError(f'Only the two players can request a {action}.')
    if prior := cog.duel_votes.get(match.id):
        if prior.open_for(match):
            if prior.opponent == uid and prior.action == action and action != 'reroll':
                await prior.resolve(match, True)
                return True
            raise BlitzError(f'There’s already a {prior.action} request in <#{match.channel_id}>.')
        await prior.close()
    opponent = next(user for user in users if user != uid)
    vote = DuelVote(cog, match, opponent, action, key)
    if not vote.open_for(match):
        if action == 'reroll':
            if match.state in ('cancelled', 'finished'):
                raise BlitzError('This duel was cancelled.' if match.state == 'cancelled' else 'This duel has ended.')
            if not display.playing(match) or match.next_at is not None:
                raise BlitzError(display.stage(match))
            raise BlitzError('That problem is no longer open. Check the current board.')
        raise BlitzError('The clock has changed. Check the current board.')
    thread = cog.bot.get_channel(match.channel_id) or await cog.bot.fetch_channel(match.channel_id)
    allowed = discord.AllowedMentions.none()
    allowed.users = [discord.Object(id=opponent)]
    vote.message = await thread.send(content=vote.prompt(uid), view=vote, allowed_mentions=allowed)
    cog.duel_votes[match.id] = vote
    return False


class DuelVote(discord.ui.View):
    """An unanswered request never changes the saved game or clock."""
    def __init__(self, cog, match, opponent, action, key):
        super().__init__(timeout=60)
        self.cog, self.match_id = cog, match.id
        self.guild, self.thread = match.guild_id, match.channel_id
        self.opponent, self.action, self.key = opponent, action, key
        self.position = len(match.events), len(match.tiles)
        self.letter = rules.LETTERS[len(match.events)] if action == 'reroll' and judge.current(match) else None
        self.deadline = time.time() + 60
        # A paused duel can outlive its original deadline.
        if action != 'resume' and match.ends_at is not None:
            self.deadline = min(self.deadline, match.ends_at)
        self.message = None

    def prompt(self, uid):
        if self.action == 'reroll':
            request = f'reroll **{self.letter}**. Do you agree?'
            detail = 'Same rating and points. Time spent on this problem is refunded.'
        else:
            request = f'**{self.action}** the duel. Do you agree?'
            detail = 'The clock keeps running.' if self.action == 'pause' else 'The clock stays paused.'
        return (f'<@{self.opponent}>, <@{uid}> wants to {request}\n'
                f'-# {detail} Expires <t:{int(self.deadline)}:R>.')

    def open_for(self, match):
        if (time.time() >= self.deadline or self.opponent not in display.duel_users(match)
                or timing.delivering(match) or match.context.get('reroll')):
            return False
        if self.action == 'resume':
            return timing.paused(match) and bool(match.context.get('player_pause'))
        if not display.playing(match) or self.position != (len(match.events), len(match.tiles)):
            return False
        if self.action == 'reroll':
            tile = judge.current(match)
            return bool(tile and tile.problem.key == self.key)
        return True

    async def close(self, note=None):
        if self.cog.duel_votes.get(self.match_id) is not self:
            return
        self.cog.duel_votes.pop(self.match_id)
        self.stop()
        note = note or f'{self.action.title()} request closed.'
        try:
            await self.message.edit(content=note, view=None, allowed_mentions=discord.AllowedMentions.none())
        except (discord.HTTPException, OSError):
            self.cog.logger.warning('Could not remove %s controls for %s', self.action, self.match_id)

    async def on_timeout(self):
        await self.close(f'{self.action.title()} request expired.')

    @discord.ui.button(label='Agree', style=discord.ButtonStyle.primary)
    async def agree(self, interaction, button):
        await self.answer(interaction, True)

    @discord.ui.button(label='Decline')
    async def decline(self, interaction, button):
        await self.answer(interaction, False)

    async def answer(self, interaction, accepted):
        if (interaction.guild_id, interaction.channel_id, interaction.user.id) != (
                self.guild, self.thread, self.opponent):
            raise BlitzError('Only the other player can answer this request.')
        await interaction.response.defer()
        async with self.cog.service.lock(self.guild, self.thread):
            match = self.cog.store.get(self.match_id)
            if self.cog.duel_votes.get(self.match_id) is not self or not self.open_for(match):
                await self.close()
                raise BlitzError(f'This {self.action} request has closed.')
            await self.resolve(match, accepted)
        if accepted:
            await self.cog.publish_pending(match)

    async def resolve(self, match, accepted):
        if not accepted:
            note = f'{self.action.title()} declined.'
            if self.action == 'reroll':
                note += f' Keep playing **{self.letter}**.'
            return await self.close(note)
        if self.action == 'reroll':
            begin_reroll(match)
            note = f'Reroll agreed. Finding a new **{self.letter}**…'
        else:
            note = change_clock(match, self.action, staff=False)
        self.cog.store.save(match)
        await self.close(note)

    async def on_error(self, interaction, error, item):
        from .board import BlitzBoard
        await BlitzBoard.on_error(self, interaction, error, item)
