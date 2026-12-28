"""Player and staff actions on the shared Blitz board."""
import time

import discord

from tle.blitz.accounts import is_moderator
from tle.blitz.model import BlitzError

from . import display, judge, rules, timing


async def toggle_pause(cog, saved, interaction, action):
    if not is_moderator(interaction.user):
        raise BlitzError('Only an Admin or Moderator can pause or resume a duel.')
    await interaction.response.defer()
    async with cog.service.lock(saved.guild_id, saved.channel_id):
        match = cog.store.get(saved.id)
        if not display.duel_users(match) or match.guild_id != interaction.guild_id:
            raise BlitzError('This duel is unavailable.')
        if timing.delivering(match):
            raise BlitzError('The clock is held until the board updates.')
        if match.context.get('reroll'):
            raise BlitzError('The clock resumes automatically after the problem check.')
        if action == 'pause':
            timing.pause(match, time.time())
            note = 'Duel paused by a moderator. Submissions during the pause won’t count.'
        else:
            timing.resume(match, time.time())
            note = 'Duel resumed by a moderator.'
        cog.store.save(match, feed=[note])
    await cog.publish_pending(match)


def can_skip(match, key):
    tile = judge.current(match)
    return bool(tile and tile.problem.key == key and display.playing(match))


async def request_skip(cog, saved, uid, key):
    async with cog.service.lock(saved.guild_id, saved.channel_id):
        match = cog.store.get(saved.id)
        users = display.duel_users(match)
        if uid not in users:
            raise BlitzError('Only the two players can request a skip.')
        if not can_skip(match, key):
            raise BlitzError('That problem is no longer open. Check the current board.')
        if prior := cog.skip_votes.get(match.id):
            if prior.open_for(match):
                raise BlitzError(f'There’s already a skip request in <#{match.channel_id}>.')
            await prior.close('Skip request closed.')
        opponent = next(user for user in users if user != uid)
        letter = rules.LETTERS[len(match.events)]
        thread = cog.bot.get_channel(match.channel_id) or await cog.bot.fetch_channel(match.channel_id)
        vote = SkipVote(cog, match, opponent, key, letter)
        allowed = discord.AllowedMentions.none()
        allowed.users = [discord.Object(id=opponent)]
        vote.message = await thread.send(
            content=f'<@{opponent}>, <@{uid}> wants to skip **{letter}**. Agree to replace it?\n'
                    f'-# Same rating and points. Expires <t:{int(vote.deadline)}:R>.',
            view=vote, allowed_mentions=allowed)
        cog.skip_votes[match.id] = vote


class SkipVote(discord.ui.View):
    """An unanswered vote never stops the clock or changes the saved game."""
    def __init__(self, cog, match, opponent, key, letter):
        super().__init__(timeout=60)
        self.cog, self.match_id, self.key = cog, match.id, key
        self.guild, self.thread = match.guild_id, match.channel_id
        self.opponent, self.letter = opponent, letter
        self.deadline = min(time.time() + 60, match.ends_at)
        self.message = None

    def open_for(self, match):
        return time.time() < self.deadline and can_skip(match, self.key)

    async def close(self, note):
        if self.cog.skip_votes.get(self.match_id) is not self:
            return
        self.cog.skip_votes.pop(self.match_id)
        self.stop()
        try:
            await self.message.edit(content=note, view=None, allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException:
            self.cog.logger.warning('Could not remove skip controls for %s', self.match_id)

    async def on_timeout(self):
        await self.close(f'Skip request for **{self.letter}** expired.')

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
            if (self.cog.skip_votes.get(self.match_id) is not self or not self.open_for(match)
                    or self.opponent not in display.duel_users(match)):
                await self.close('Skip request closed.')
                raise BlitzError('This skip request has closed.')
            if not accepted:
                return await self.close(f'Skip declined. Keep playing **{self.letter}**.')
            timing.pause(match, time.time())
            match.context['reroll'] = self.key
            self.cog.store.save(match)
            await self.close(f'Skip agreed. Finding a new **{self.letter}**…')
        await self.cog.publish_pending(match)

    async def on_error(self, interaction, error, item):
        from .board import BlitzBoard
        await BlitzBoard.on_error(self, interaction, error, item)
